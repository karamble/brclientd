// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/companyzero/bisonrelay/client"
	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/companyzero/bisonrelay/client/resources"
	"github.com/companyzero/bisonrelay/client/resources/simplestore"
	"github.com/companyzero/bisonrelay/rpc"
	"github.com/decred/slog"
)

// switchableProvider is a resources.Provider whose delegate can be swapped at
// runtime. BR binds one provider at the resource root; this lets a node flip
// between hosting static pages and a simplestore without restarting the BR
// client (the store controller swaps the delegate).
//
// It also carries an optional override delegate: when a third-party service
// docks on the resources interface, override is set and takes precedence over
// active for as long as it is connected. With no override (nobody docked) the
// node behaves exactly as before - off/pages/store per active - so the feature
// is inert until a service connects.
type switchableProvider struct {
	mu       sync.RWMutex
	active   resources.Provider
	override resources.Provider
}

func (s *switchableProvider) Fulfill(ctx context.Context, uid clientintf.UserID,
	req *rpc.RMFetchResource) (*rpc.RMFetchResourceReply, error) {

	s.mu.RLock()
	p := s.override
	if p == nil {
		p = s.active
	}
	s.mu.RUnlock()
	if p == nil {
		// No delegate means hosting is deactivated. Return ErrProviderNotFound
		// (not a NotFound reply) so client.handleFetchResource sends nothing
		// back to the peer, matching upstream's "no resources.upstream" node. A
		// NotFound reply would still be delivered and render as an empty page.
		return nil, resources.ErrProviderNotFound
	}
	return p.Fulfill(ctx, uid, req)
}

func (s *switchableProvider) set(p resources.Provider) {
	s.mu.Lock()
	s.active = p
	s.mu.Unlock()
}

// setOverride installs (or clears, with nil) the override delegate.
func (s *switchableProvider) setOverride(p resources.Provider) {
	s.mu.Lock()
	s.override = p
	s.mu.Unlock()
}

// Resource-hosting modes. A node serves one at a time (BR binds a single
// resource provider at the root). hostModeOff binds no delegate so the node
// serves nothing over the relay, mirroring upstream BR's empty resources.upstream.
const (
	hostModeOff   = "off"
	hostModePages = "pages"
	hostModeStore = "store"
)

// storeMode is the persisted hosting choice. PayType/Account/ShipCharge are
// retained across off/pages so switching back to the store remembers them.
type storeMode struct {
	Mode       string  `json:"mode"`
	PayType    string  `json:"pay_type"`
	Account    string  `json:"account"`
	ShipCharge float64 `json:"ship_charge"`
}

// storeController owns the resource-hosting mode for this node. It binds the
// switchableProvider to either a filesystem pages resource or a running
// simplestore, persists the choice, and can flip between them at runtime.
type storeController struct {
	prov     *switchableProvider
	remote   *remoteProvider
	client   *client.Client
	lnPay    *client.DcrlnPaymentClient
	notifs   *notifBus
	notes    *notificationStore
	logFn    func(subsys string) slog.Logger
	pagesDir string
	storeDir string
	modeFile string
	rootCtx  context.Context

	mu          sync.Mutex
	mode        storeMode
	store       *simplestore.Store
	storeCancel context.CancelFunc
	storeDone   chan struct{}

	// dockMu serializes DockResources/UndockResources transitions across
	// remoteProvider and switchableProvider so override state stays atomic.
	dockMu sync.Mutex

	// Per-artifact mutexes serialize read-modify-write mutations on store
	// products, orders, and templates.
	productsMu  sync.Mutex
	ordersMu    sync.Mutex
	templatesMu sync.Mutex
}

// newStoreController builds the controller, preferring a previously-persisted
// mode over the passed config default. applyInitial must be called once to bind
// the provider.
func newStoreController(rootCtx context.Context, prov *switchableProvider, c *client.Client,
	lnPay *client.DcrlnPaymentClient, notifs *notifBus, notes *notificationStore,
	logFn func(string) slog.Logger,
	pagesDir, storeDir string, def storeMode) *storeController {

	ctrl := &storeController{
		prov:     prov,
		remote:   newRemoteProvider(logFn("RSRC"), c, 0),
		client:   c,
		lnPay:    lnPay,
		notifs:   notifs,
		notes:    notes,
		logFn:    logFn,
		pagesDir: pagesDir,
		storeDir: storeDir,
		modeFile: filepath.Join(filepath.Dir(storeDir), "store-mode.json"),
		rootCtx:  rootCtx,
		mode:     def,
	}
	if m, ok := ctrl.loadMode(); ok {
		ctrl.mode = m
	}
	return ctrl
}

// applyInitial binds the provider for the current mode (and starts the store if
// in store mode). Called once after the BR client exists.
func (s *storeController) applyInitial() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyModeLocked()
}

// applyModeLocked binds the resource provider for s.mode. An unknown/empty mode
// is treated as off so a node never serves something it was not configured to.
func (s *storeController) applyModeLocked() error {
	switch s.mode.Mode {
	case hostModeStore:
		return s.enableStoreLocked()
	case hostModePages:
		return s.enablePagesLocked()
	default:
		return s.enableOffLocked()
	}
}

// Mode returns the current hosting mode.
func (s *storeController) Mode() storeMode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode
}

// SetMode switches hosting at runtime and persists the choice. Disabling the
// store cancels its invoice watcher, so orders awaiting payment will not
// auto-settle until the store is re-enabled.
func (s *storeController) SetMode(m storeMode) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := s.mode
	s.stopStoreLocked()
	s.mode = m
	if err := s.applyModeLocked(); err != nil {
		// Roll back in-memory mode and restore the previous provider so
		// Mode() never reports a failed mode.
		s.mode = prev
		_ = s.applyModeLocked()
		return err
	}
	if err := s.saveMode(); err != nil {
		s.stopStoreLocked()
		s.mode = prev
		_ = s.applyModeLocked()
		return err
	}
	return nil
}

// DockResources connects a third-party service as the live resource provider,
// receiving inbound fetch events on ch. It returns false if a service is
// already docked (single occupant). While docked, the switchableProvider's
// override routes every fetch to the service; the configured off/pages/store
// mode is left untouched and resumes automatically on undock.
func (s *storeController) DockResources(ch chan resourceRequestEvent) bool {
	s.dockMu.Lock()
	defer s.dockMu.Unlock()
	if !s.remote.attach(ch) {
		return false
	}
	s.prov.setOverride(s.remote)
	return true
}

// UndockResources disconnects the service and reverts to the configured mode.
func (s *storeController) UndockResources(ch chan resourceRequestEvent) {
	s.dockMu.Lock()
	defer s.dockMu.Unlock()
	s.remote.detach(ch)
	if !s.remote.docked() {
		s.prov.setOverride(nil)
	}
}

// FulfillResource delivers a docked service's reply to the waiting fetch.
func (s *storeController) FulfillResource(rep resourceReply) {
	s.remote.deliverReply(rep)
}

// ResourcesDocked reports whether a service currently holds the interface.
func (s *storeController) ResourcesDocked() bool { return s.remote.docked() }

// enableOffLocked deactivates hosting: the switchableProvider's delegate is
// cleared, so any remote FetchResource hits the nil-delegate path and gets
// ResourceStatusNotFound regardless of files on disk.
func (s *storeController) enableOffLocked() error {
	s.prov.set(nil)
	return nil
}

func (s *storeController) enablePagesLocked() error {
	if s.pagesDir == "" {
		s.prov.set(nil)
		return nil
	}
	if err := ensurePagesDir(s.pagesDir); err != nil {
		return fmt.Errorf("prepare pages dir: %w", err)
	}
	if err := verifyPagesTree(s.pagesDir); err != nil {
		return fmt.Errorf("validate pages dir: %w", err)
	}
	s.prov.set(resources.NewFilesystemResource(s.pagesDir, s.logFn("PAGE")))
	return nil
}

// verifyPagesTree checks on-disk pages before mounting FilesystemResource so
// restored or pre-existing files cannot smuggle symlinks or out-of-root
// localfilename= embeds past handlePagesLocalSave.
func verifyPagesTree(pagesDir string) error {
	root, err := os.OpenRoot(pagesDir)
	if err != nil {
		return err
	}
	defer root.Close()
	return filepath.WalkDir(pagesDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == pagesDir {
			return nil
		}
		rel, err := filepath.Rel(pagesDir, p)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to host pages containing symlink %q", slashRel)
		}
		if d.IsDir() || !strings.HasSuffix(strings.ToLower(d.Name()), ".md") {
			return nil
		}
		data, err := root.ReadFile(slashRel)
		if err != nil {
			return fmt.Errorf("read page %q: %w", slashRel, err)
		}
		if templateHasUnsafeEmbed(string(data)) {
			return fmt.Errorf("page %q contains unsafe localfilename embed", slashRel)
		}
		return nil
	})
}

// verifyStoreTree checks on-disk simplestore templates, product sendfilenames,
// and order snapshots before starting simplestore so restored or pre-existing
// files cannot exfiltrate arbitrary host files via ProcessEmbeds or SendFile.
func (s *storeController) verifyStoreTree() error {
	root, err := os.OpenRoot(s.storeDir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := filepath.WalkDir(s.storeDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == s.storeDir {
			return nil
		}
		rel, err := filepath.Rel(s.storeDir, p)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to host store containing symlink %q", slashRel)
		}
		if d.IsDir() || !strings.HasSuffix(strings.ToLower(d.Name()), ".tmpl") {
			return nil
		}
		data, err := root.ReadFile(slashRel)
		if err != nil {
			return fmt.Errorf("read template %q: %w", slashRel, err)
		}
		if templateHasUnsafeEmbed(string(data)) {
			return fmt.Errorf("template %q contains unsafe localfilename embed", slashRel)
		}
		return nil
	}); err != nil {
		return err
	}
	products, err := s.listProducts()
	if err != nil {
		return fmt.Errorf("read store products: %w", err)
	}
	for _, prod := range products {
		if prod.SendFilename != "" {
			if err := s.validateOnDiskSendFilename(prod.SendFilename); err != nil {
				return fmt.Errorf("product %q has unsafe sendfilename %q: %w", prod.SKU, prod.SendFilename, err)
			}
		}
	}
	orders, err := s.listOrders()
	if err != nil {
		return fmt.Errorf("read store orders: %w", err)
	}
	for _, ord := range orders {
		for _, item := range ord.Cart.Items {
			if item == nil || item.Product == nil || item.Product.SendFilename == "" {
				continue
			}
			if err := s.validateOnDiskSendFilename(item.Product.SendFilename); err != nil {
				return fmt.Errorf("order %d has unsafe sendfilename %q: %w", uint64(ord.ID), item.Product.SendFilename, err)
			}
		}
	}
	return nil
}

// validateOnDiskSendFilename verifies a raw SendFilename persisted in
// products/*.toml or orders/*/*.json is already a clean store-relative path
// that simplestore.invoiceSettled cannot resolve outside storeDir (unlike
// validateStoreMediaRel alone, which normalizes leading "/" and ".." via
// filepath.Clean("/"+p) and expects the caller to overwrite with the cleaned
// result).
func (s *storeController) validateOnDiskSendFilename(raw string) error {
	if raw == "" {
		return nil
	}
	if filepath.IsAbs(raw) || strings.HasPrefix(raw, "/") || strings.Contains(raw, "\\") || strings.Contains(raw, "..") {
		return fmt.Errorf("path escapes store directory")
	}
	rel, err := s.validateStoreMediaRel(raw)
	if err != nil {
		return err
	}
	if rel != raw {
		return fmt.Errorf("path %q is not canonical store-relative (%q)", raw, rel)
	}
	return nil
}

func (s *storeController) enableStoreLocked() error {
	// WriteTemplate returns nil when it seeds a fresh (empty) store dir and
	// os.ErrExist when a store already exists. On a fresh seed, overlay the
	// dcrpulse themed demo (replacing the bare simplestore sample); never touch
	// an existing store.
	werr := simplestore.WriteTemplate(s.storeDir)
	if werr != nil && !errors.Is(werr, os.ErrExist) {
		return fmt.Errorf("write simplestore template: %w", werr)
	}
	if werr == nil {
		if err := seedDemoStore(s.storeDir); err != nil {
			return fmt.Errorf("seed demo store: %w", err)
		}
	}
	if err := s.verifyStoreTree(); err != nil {
		return fmt.Errorf("validate store dir: %w", err)
	}
	payType := s.mode.PayType
	if payType == "" {
		payType = "ln"
	}
	configuredPayType := payType
	st, err := simplestore.New(simplestore.Config{
		Root:        s.storeDir,
		Log:         s.logFn("SSTR"),
		LiveReload:  true,
		Client:      s.client,
		PayType:     simplestore.PayType(payType),
		Account:     s.mode.Account,
		ShipCharge:  s.mode.ShipCharge,
		LNPayClient: s.lnPay,
		ExchangeRateProvider: func() float64 {
			dcrPrice, _ := s.client.Rates().Get()
			return dcrPrice
		},
		OrderPlaced: func(order *simplestore.Order, msg string) {
			s.publishOrder("store-order-placed", order, msg)
			s.addOrderNote("New store order", order)
			s.warnIfLNFellBack(order, configuredPayType)
		},
		StatusChanged: func(order *simplestore.Order, msg string) {
			// BR v0.2.4's invoiceExpired() marks expired orders StatusPaid
			// (a copy of invoiceSettled; see cancelIfExpired). Intercept first.
			if s.cancelIfExpired(order, msg) {
				return
			}
			s.publishOrder("store-order-status", order, msg)
			if order.Status == simplestore.StatusPaid {
				s.addOrderNote("Store payment received", order)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("init simplestore: %w", err)
	}
	storeCtx, cancel := context.WithCancel(s.rootCtx)
	done := make(chan struct{})
	s.store = st
	s.storeCancel = cancel
	s.storeDone = done
	go func() {
		defer close(done)
		if err := st.Run(storeCtx); err != nil && !errors.Is(err, context.Canceled) {
			s.logFn("SSTR").Errorf("simplestore.Run exited: %v", err)
		}
	}()
	s.prov.set(st)
	return nil
}

func (s *storeController) stopStoreLocked() {
	done := s.storeDone
	if s.storeCancel != nil {
		s.storeCancel()
		s.storeCancel = nil
	}
	s.store = nil
	s.storeDone = nil
	if done != nil {
		// Wait briefly for the retiring simplestore.Run to stop its fsnotify
		// and invoice watchers before starting a replacement on storeDir.
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			if s.logFn != nil {
				s.logFn("SSTR").Warnf("simplestore.Run did not exit within 5s of cancel")
			}
		}
	}
}

func (s *storeController) publishOrder(typ string, order *simplestore.Order, msg string) {
	s.notifs.Publish(NotifEvent{
		Type: typ,
		Payload: map[string]any{
			"order_id": uint64(order.ID),
			"user":     order.User.String(),
			"status":   string(order.Status),
			"msg":      msg,
		},
	})
}

// addOrderNote records a persisted bell note for a store order event (a new
// order or a settled payment) so the dashboard's notification bell surfaces it.
func (s *storeController) addOrderNote(subject string, order *simplestore.Order) {
	if s.notes == nil {
		return
	}
	buyer := order.User.String()
	if nick, err := s.client.UserNick(order.User); err == nil && nick != "" {
		buyer = nick
	}
	detail := fmt.Sprintf("Order #%d for $%.2f from %s", uint64(order.ID), order.Total(), buyer)
	s.notes.add("info", subject, detail, order.User.String())
}

// warnIfLNFellBack notifies the store owner when a Lightning-configured store
// could not invoice an order and fell back to on-chain (e.g. not enough inbound
// capacity). The bell note links to the Lightning channels page so the owner
// can request an inbound channel.
func (s *storeController) warnIfLNFellBack(order *simplestore.Order, configuredPayType string) {
	if s.notes == nil || configuredPayType != "ln" || order.PayType == simplestore.PayTypeLN {
		return
	}
	buyer := order.User.String()
	if nick, err := s.client.UserNick(order.User); err == nil && nick != "" {
		buyer = nick
	}
	detail := fmt.Sprintf("Order #%d from %s could not get a Lightning invoice "+
		"(likely not enough inbound capacity) and fell back to an on-chain address. "+
		"Request an inbound channel to receive Lightning payments.", uint64(order.ID), buyer)
	s.notes.addLink("warn", "Lightning unavailable - order paid on-chain", detail,
		order.User.String(), "/wallet/lightning/channels")
}

func (s *storeController) loadMode() (storeMode, bool) {
	var log slog.Logger
	if s.logFn != nil {
		log = s.logFn("SSTR")
	}
	data, err := os.ReadFile(s.modeFile)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) && log != nil {
			log.Warnf("Unable to read %s: %v", filepath.Base(s.modeFile), err)
		}
		return storeMode{}, false
	}
	var m storeMode
	if err := json.Unmarshal(data, &m); err != nil {
		if log != nil {
			log.Warnf("Unable to parse %s (falling back to default): %v", filepath.Base(s.modeFile), err)
		}
		backupCorruptFile(s.modeFile, log)
		return storeMode{}, false
	}
	if m.Mode == "" {
		m.Mode = hostModeOff
	}
	return m, true
}

func (s *storeController) saveMode() error {
	data, err := json.Marshal(s.mode)
	if err != nil {
		return err
	}
	return atomicWriteFile(s.modeFile, data, 0o600)
}
