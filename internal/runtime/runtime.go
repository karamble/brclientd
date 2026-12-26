// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

// Package runtime hosts brclientd's long-running surfaces: the companion mTLS
// StatusServer HTTP/NDJSON/WebSocket API, the Bison Relay client core
// (client.Run), the optional BR-MCP client bridge, and the full clientrpc
// JSON-RPC WebSocket listener (Version, Chat, GC, Posts, Payments, Resources,
// and Content services, started after dcrlnd gates and identity provisioning).
package runtime

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/companyzero/bisonrelay/client"
	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/companyzero/bisonrelay/client/rpcserver"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"
	"golang.org/x/sync/errgroup"

	"github.com/karamble/brclientd/internal/certgen"
	"github.com/karamble/brclientd/internal/identity"
	"github.com/karamble/brclientd/internal/setup"
)

// Config bundles every parameter runtime.Run needs.
type Config struct {
	Log             slog.Logger
	LogFn           func(subsys string) slog.Logger
	Certs           certgen.Triplet
	ClientRPCListen []string
	StatusListen    string
	MCPListen       string
	AppName         string
	AppVersion      string
	BRServer        string
	// BRServerDirect dials BRServer directly as the relay instead of
	// resolving it through a seeder query.
	BRServerDirect bool
	// PayScheme selects how relay fees are paid: paySchemeDcrlnd (default)
	// runs the dcrlnd gates and pays over LN; paySchemeFree skips dcrlnd
	// entirely and only works against a relay with a free pay scheme.
	PayScheme         string
	DB                *clientdb.DB
	DcrlndTLSCert     string
	DcrlndMacaroon    string
	DcrlndRPCHost     string
	ReplayMsgLogsRoot string
	UploadDir         string
	MsgsRoot          string
	EmbedsRoot        string
	SeederCachePath   string
	PagesDir          string
	DataDir           string
	AppDataDir        string

	// Proxy routes the BR relay/seeder connection through a SOCKS5 proxy. The
	// dcrlnd gRPC connection is local and stays direct. Mirrors dcrd's flags.
	ProxyAddr    string
	ProxyUser    string
	ProxyPass    string
	TorIsolation bool
	CircuitLimit uint32

	// SimpleStore hosting. When StoreEnabled, the node serves a simplestore
	// from StoreDir over the relay instead of static pages (one resource
	// provider binds at the root). StorePayType is "ln" or "onchain".
	StoreEnabled    bool
	StoreDir        string
	StorePayType    string
	StoreAccount    string
	StoreShipCharge float64
}

// ErrRestartRequested is returned by Run when a settings change needs the
// daemon to restart: client.Config values are fixed at client construction,
// so the process exits cleanly and the container supervisor relaunches it
// with the persisted settings.
var ErrRestartRequested = errors.New("restart requested for settings change")

// Payment scheme values accepted in Config.PayScheme. Mirrors the config
// package's PaySchemeDcrlnd/PaySchemeFree (runtime avoids importing config).
const (
	paySchemeDcrlnd = "dcrlnd"
	paySchemeFree   = "free"
)

// Run starts the companion mTLS StatusServer immediately, waits for the dcrlnd
// wallet and hub-channel gates (unless running on payscheme=free), starts the
// Bison Relay client core and optional BR-MCP bridge, serves the one-shot
// pre-setup endpoint on the clientrpc address while no local identity exists,
// and then binds the full clientrpc JSON-RPC server. Blocks until ctx is
// cancelled or a worker exits with an error.
func Run(ctx context.Context, cfg Config) error {
	// Own cancel so any early return or restore unwinds all already-running
	// goroutines (including statusSrv and c.Run/clientdb) before Run returns.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tracker := NewTracker(cfg.Log)
	notifs := newNotifBus(cfg.LogFn("NOTF"))
	audioRouter := NewRTDTAudioRouter(cfg.LogFn("RTAU"))
	rtdtInvites := NewRTDTInviteStore()
	callCosts := NewRTDTCallCosts()
	reinvites := newGCReinviteTracker()
	unrepl := newUnreplTracker()
	downloadCaps := newDownloadCapTracker()
	notes := newNotificationStore(cfg.DataDir, cfg.Log)
	brSettings := newBRSettingsStore(cfg.DataDir, cfg.Log)
	groups := newContactGroupsStore(cfg.DataDir, cfg.Log)
	paidShares := newPaidSharesCache()
	effectiveBehavior := brSettings.behavior()
	restartCh := make(chan struct{})

	g, gctx := errgroup.WithContext(ctx)
	waited := false
	defer func() {
		cancel()
		if !waited {
			_ = g.Wait()
		}
	}()

	// /status comes up before anything else so the dashboard can render
	// the gate stages while we wait for dcrlnd to unlock + the channel to
	// hub to activate. clientrpc itself is deferred until after the
	// identity check below, because the pre-setup endpoint claims port
	// 7676 in the no-identity case and would conflict with an early
	// clientrpc bind.
	// One dialer for everything brclientd sends out: the relay, the BR
	// client's own HTTP, the seeder query and the price fallback.
	outDial := proxyDialFunc(proxySettings{
		Addr: cfg.ProxyAddr, User: cfg.ProxyUser, Pass: cfg.ProxyPass,
		Isolation: cfg.TorIsolation, CircuitLimit: cfg.CircuitLimit,
	})
	outHTTP := outboundHTTPClient(outDial)

	statusSrv := &StatusServer{
		Outbound:             outHTTP,
		Log:                  cfg.LogFn("STAT"),
		Certs:                cfg.Certs,
		Listen:               cfg.StatusListen,
		Tracker:              tracker,
		DB:                   cfg.DB,
		UploadDir:            cfg.UploadDir,
		MsgsRoot:             cfg.MsgsRoot,
		EmbedsRoot:           cfg.EmbedsRoot,
		Notifs:               notifs,
		AudioRouter:          audioRouter,
		Invites:              rtdtInvites,
		CallCosts:            callCosts,
		Reinvites:            reinvites,
		Unrepl:               unrepl,
		DownloadCaps:         downloadCaps,
		Notes:                notes,
		Groups:               groups,
		Settings:             brSettings,
		EffectiveBehavior:    effectiveBehavior,
		RestartCh:            restartCh,
		PagesDir:             cfg.PagesDir,
		DataDir:              cfg.DataDir,
		AppDataDir:           cfg.AppDataDir,
		AppName:              cfg.AppName,
		AppVersion:           cfg.AppVersion,
		onSharedFilesChanged: paidShares.Invalidate,
	}
	g.Go(func() error { return statusSrv.Run(gctx) })

	// Connecting to dcrlnd must come AFTER the status server kicks off:
	// on a fresh stack the dcrlnd cert doesn't exist until the user runs
	// the LN setup wizard, and waitForDcrlndConnect blocks until it
	// appears. If this ran before the status server, port 7677 would
	// never open and the dashboard / docker healthcheck would have
	// nothing to talk to. On the free scheme there is no dcrlnd at all:
	// the gates are skipped and dcrlndPay stays nil (LN-only surfaces
	// degrade gracefully; the relay must charge nothing).
	var dcrlndPay *client.DcrlnPaymentClient
	if cfg.PayScheme == paySchemeFree {
		cfg.Log.Infof("Payment scheme: free (dcrlnd gates skipped)")
		tracker.MarkDcrlndReady()
		tracker.MarkChannelReady()
	} else {
		var err error
		dcrlndPay, err = waitForDcrlndConnect(gctx, cfg.DcrlndTLSCert, cfg.DcrlndMacaroon, cfg.DcrlndRPCHost, cfg.LogFn("LNPC"))
		if err != nil {
			return err
		}
		if err := waitForDcrlndUnlocked(gctx, dcrlndPay, tracker, cfg.LogFn("LNGT")); err != nil {
			return err
		}
		if err := waitForChannelToHub(gctx, dcrlndPay, tracker, outHTTP, cfg.BRServer, cfg.BRServerDirect, cfg.LogFn("CHGT")); err != nil {
			return err
		}
	}
	var payClient clientintf.PaymentClient = clientintf.FreePaymentClient{}
	if dcrlndPay != nil {
		payClient = dcrlndPay
	}

	identityChan := make(chan *zkidentity.FullIdentity, 1)

	// The store controller flips this provider between filesystem pages and a
	// simplestore at runtime; the BR client only ever sees the one wrapper.
	storeProv := &switchableProvider{}

	c, err := startBRClient(BRClientCfg{
		DB:              cfg.DB,
		PayClient:       payClient,
		DcrlndPay:       dcrlndPay,
		BRServer:        cfg.BRServer,
		BRServerDirect:  cfg.BRServerDirect,
		SeederCachePath: cfg.SeederCachePath,
		MsgsRoot:        cfg.MsgsRoot,
		Dial:            outDial,
		ProxyAddr:       cfg.ProxyAddr,
		ProxyUser:       cfg.ProxyUser,
		ProxyPass:       cfg.ProxyPass,
		TorIsolation:    cfg.TorIsolation,
		CircuitLimit:    cfg.CircuitLimit,
		Tracker:         tracker,
		Notifs:          notifs,
		AudioRouter:     audioRouter,
		Invites:         rtdtInvites,
		CallCosts:       callCosts,
		Reinvites:       reinvites,
		Unrepl:          unrepl,
		DownloadCaps:    downloadCaps,
		Notes:           notes,
		Groups:          groups,
		PaidShares:      paidShares,
		Behavior:        effectiveBehavior,
		LogFn:           cfg.LogFn,
		IdentityChan:    identityChan,
		ResProvider:     storeProv,
	})
	if err != nil {
		return err
	}
	statusSrv.SetClient(c)
	statusSrv.SetLNPay(dcrlndPay)

	// BR-MCP client: lets local MCP agents call tool services offered by
	// Bison Relay bots (github.com/karamble/brmcp/bridge), with payments
	// gated by the persisted settings. The listener only binds when
	// enabled there.
	mcpBridge, err := newMCPBridge(gctx, c, cfg.DataDir, cfg.MCPListen, cfg.LogFn("MCPC"))
	if err != nil {
		return err
	}
	statusSrv.SetMCPEngine(mcpBridge)

	// Auto-archive contacts unheard past the configured threshold.
	g.Go(func() error { return groupsSweeper(gctx, c, groups, notifs) })

	// Once per identity: seed the last-read marks unread counts start from.
	g.Go(func() error { return seedLastRead(gctx, c, cfg.DB, cfg.DataDir, cfg.LogFn("UNRD")) })

	// One-shot: a restore-triggered boot leaves a marker; initiate KX
	// resets with all restored contacts once the server session is up.
	kxMarker := setup.KXResetMarkerPath(cfg.AppDataDir)
	g.Go(func() error {
		return runPostRestoreKXReset(gctx, c, tracker, kxMarker, cfg.LogFn("KXRS"))
	})

	// A contact whose oversized unacknowledged message was removed at start
	// gets its session reset once the server session is up.
	unackedMarker := setup.UnackedResetMarkerPath(cfg.AppDataDir)
	g.Go(func() error {
		return runUnackedKXReset(gctx, tracker, unackedMarker, func(uid clientintf.UserID) (string, error) {
			ru, err := c.UserByID(uid)
			if err != nil {
				return "", errUnackedResetNoContact
			}
			return ru.Nick(), c.ResetRatchet(uid)
		}, notes, cfg.LogFn("KXRS"))
	})

	// Bind the resource provider for the persisted/default hosting mode (pages
	// or simplestore) now that the client exists, and expose the controller so
	// the dashboard can flip modes at runtime.
	defaultMode := hostModeOff
	if cfg.StoreEnabled {
		defaultMode = hostModeStore
	}
	storeCtrl := newStoreController(gctx, storeProv, c, dcrlndPay, notifs, notes, cfg.LogFn,
		cfg.PagesDir, cfg.StoreDir, storeMode{
			Mode:       defaultMode,
			PayType:    cfg.StorePayType,
			Account:    cfg.StoreAccount,
			ShipCharge: cfg.StoreShipCharge,
		})
	statusSrv.SetStoreController(storeCtrl)
	if err := storeCtrl.applyInitial(); err != nil {
		return err
	}

	g.Go(func() error {
		err := c.Run(gctx)
		if err == nil || errors.Is(err, context.Canceled) {
			return nil
		}
		cfg.Log.Errorf("BR client.Run exited: %v", err)
		return err
	})

	// Drive BR's exchange-rate fetcher (DCR/USD + BTC/USD from api.decred.org
	// / dcrdata) while exchange rates are on. It self-throttles to a 10 minute
	// refresh and exits with the context; the /rates endpoint reads the cached
	// value via c.Rates().Get.
	rates := newRatesSwitch(gctx, c.Rates().Run, func() {
		c.Rates().Set(0, 0)
		statusSrv.ClearRatesCache()
	})
	rates.Set(effectiveBehavior.ExchangeRates)
	statusSrv.SetRatesSwitch(rates)

	select {
	case <-cfg.DB.RunStarted():
	case <-gctx.Done():
		waited = true
		return g.Wait()
	}

	id, hasID, err := identity.Existing(gctx, cfg.DB)
	if err != nil {
		return fmt.Errorf("check local identity: %w", err)
	}

	var localNick string
	if id != nil {
		localNick = id.Public.Nick
	}

	if !hasID {
		cfg.Log.Infof("No local identity found; running pre-setup endpoint on %s", primaryListen(cfg.ClientRPCListen))
		tracker.SetNeedsIdentity()
		preSetup := &setup.Server{
			Log:          cfg.LogFn("SETP"),
			Certs:        cfg.Certs,
			Listen:       primaryListen(cfg.ClientRPCListen),
			IdentityChan: identityChan,
			AppDataDir:   cfg.AppDataDir,
		}
		if err := preSetup.Run(gctx); err != nil {
			if errors.Is(err, setup.ErrRestorePending) {
				// Deferred unwind cancels gctx and awaits g.Wait() before
				// returning so clientdb closes cleanly before supervisor exit.
				return setup.ErrRestorePending
			}
			return fmt.Errorf("pre-setup endpoint: %w", err)
		}
		cfg.Log.Infof("Pre-setup endpoint stopped; identity submitted")
		if pub := preSetup.CreatedPublicIdentity(); pub != nil {
			localNick = pub.Nick
		} else if existing, _, _ := identity.Existing(gctx, cfg.DB); existing != nil {
			localNick = existing.Public.Nick
		}
	}
	if localNick != "" {
		tracker.SetNick(localNick)
		cfg.Log.Infof("Local identity ready: nick=%q", localNick)
	}

	// clientrpc starts AFTER identity provisioning so it can share the
	// listen address with the pre-setup endpoint (handed off cleanly when
	// preSetup.Run returned) and so the chat / GC / posts / payments
	// services have a live *client.Client to bind into.
	g.Go(func() error { return runClientRPC(gctx, cfg, c, dcrlndPay) })

	waited = true
	return g.Wait()
}

func runClientRPC(ctx context.Context, cfg Config, c *client.Client, dcrlndPay *client.DcrlnPaymentClient) error {
	listeners, err := buildListeners(cfg.Certs, cfg.ClientRPCListen)
	if err != nil {
		return err
	}
	defer closeListeners(listeners)

	if err := os.MkdirAll(cfg.ReplayMsgLogsRoot, 0o700); err != nil {
		return fmt.Errorf("create replaymsglog dir: %w", err)
	}

	srv := rpcserver.New(rpcserver.Config{
		JSONRPCListeners: listeners,
		Log:              cfg.LogFn("RPCS"),
	})
	srv.InitVersionService(cfg.AppName, cfg.AppVersion)

	if err := srv.InitChatService(rpcserver.ChatServerCfg{
		Client:            c,
		Log:               cfg.LogFn("RPCS"),
		RootReplayMsgLogs: cfg.ReplayMsgLogsRoot,
		PayClient:         dcrlndPay,
	}); err != nil {
		return fmt.Errorf("init chat service: %w", err)
	}
	if err := srv.InitGCService(rpcserver.GCServerCfg{
		Client:            c,
		Log:               cfg.LogFn("RPCS"),
		RootReplayMsgLogs: cfg.ReplayMsgLogsRoot,
	}); err != nil {
		return fmt.Errorf("init gc service: %w", err)
	}
	if err := srv.InitPostsService(rpcserver.PostsServerCfg{
		Client:            c,
		Log:               cfg.LogFn("RPCS"),
		RootReplayMsgLogs: cfg.ReplayMsgLogsRoot,
	}); err != nil {
		return fmt.Errorf("init posts service: %w", err)
	}
	if err := srv.InitPaymentsService(rpcserver.PaymentsServerCfg{
		Client:            c,
		Log:               cfg.LogFn("RPCS"),
		RootReplayMsgLogs: cfg.ReplayMsgLogsRoot,
	}); err != nil {
		return fmt.Errorf("init payments service: %w", err)
	}
	if err := srv.InitResourcesService(rpcserver.ResourcesServerCfg{
		Client: c,
		Log:    cfg.LogFn("RPCS"),
	}); err != nil {
		return fmt.Errorf("init resources service: %w", err)
	}
	if err := srv.InitContentService(rpcserver.ContentServerCfg{
		Client:            c,
		Log:               cfg.LogFn("RPCS"),
		RootReplayMsgLogs: cfg.ReplayMsgLogsRoot,
	}); err != nil {
		return fmt.Errorf("init content service: %w", err)
	}

	for _, addr := range cfg.ClientRPCListen {
		cfg.Log.Infof("clientrpc listening on %s (mTLS, all services)", addr)
	}
	return srv.Run(ctx)
}

// ensurePagesDir creates the page-hosting root if missing and, when the
// directory is empty, seeds a starter index.md so a freshly provisioned node
// serves something at its root path instead of a 404.
func ensurePagesDir(dir string) error {
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return nil
	}
	// Fresh pages dir: seed the dcrpulse demo blog instead of a bare welcome page.
	return seedDemoPages(dir)
}

func buildListeners(certs certgen.Triplet, addresses []string) ([]net.Listener, error) {
	tlsCfg, err := certs.LoadServerTLSConfig()
	if err != nil {
		return nil, err
	}
	listeners := make([]net.Listener, 0, len(addresses))
	for _, addr := range addresses {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			closeListeners(listeners)
			return nil, fmt.Errorf("listen on %s: %w", addr, err)
		}
		listeners = append(listeners, tls.NewListener(l, tlsCfg))
	}
	return listeners, nil
}

func closeListeners(listeners []net.Listener) {
	for _, l := range listeners {
		l.Close()
	}
}

func primaryListen(listens []string) string {
	if len(listens) == 0 {
		return "0.0.0.0:7676"
	}
	return listens[0]
}
