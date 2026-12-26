// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	flags "github.com/jessevdk/go-flags"

	"github.com/karamble/brclientd/internal/certgen"
	"github.com/karamble/brclientd/internal/config"
	"github.com/karamble/brclientd/internal/identity"
	brlog "github.com/karamble/brclientd/internal/log"
	"github.com/karamble/brclientd/internal/runtime"
	"github.com/karamble/brclientd/internal/setup"
)

// Version is set at build time from the git tag via
// -ldflags "-X main.Version=...". It defaults to "dev" for plain `go build`.
var Version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flags.ErrHelp) {
			return
		}
		fmt.Fprintf(os.Stderr, "%s: %v\n", config.AppName, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.Load(args, Version)
	if err != nil {
		return err
	}

	if err := brlog.InitRotator(cfg.LogFile()); err != nil {
		return err
	}
	defer brlog.CloseRotator()
	if err := brlog.SetLevels(cfg.DebugLevel); err != nil {
		return err
	}

	brlog.BRCD.Infof("Version %s starting (%s)", Version, cfg.Network())
	brlog.BRCD.Infof("App data: %s", cfg.AppDataDir)
	brlog.BRCD.Infof("Data:     %s", cfg.DataDir)
	brlog.BRCD.Infof("Log:      %s", cfg.LogFile())

	if cfg.PayScheme == config.PaySchemeDcrlnd &&
		(cfg.Dcrlnd.TLSCertPath == "" || cfg.Dcrlnd.MacaroonPath == "") {
		return errors.New("dcrlnd.tlscertpath and dcrlnd.macaroonpath are required")
	}

	// A staged restore tarball must be extracted before anything below
	// opens the clientdb or generates certs.
	if err := applyPendingRestore(cfg); err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	certs, err := ensureCerts(cfg)
	if err != nil {
		return err
	}

	idPaths := identity.PathsIn(cfg.DataDir)
	dropOversizedUnackedRMs(idPaths.Root, setup.UnackedResetMarkerPath(cfg.AppDataDir), brlog.BRCD)
	db, err := identity.OpenDB(idPaths, brlog.BRDB)
	if err != nil {
		return fmt.Errorf("open clientdb: %w", err)
	}

	brlog.BRCD.Infof("Handing off to BR runtime (status server up first; dcrlnd connect waits inside runtime)")
	err = runtime.Run(ctx, runtime.Config{
		Log:               brlog.RUNT,
		LogFn:             brlog.LoggerFn,
		Certs:             certs,
		ClientRPCListen:   cfg.ClientRPC.Listen,
		StatusListen:      cfg.Status.Listen,
		MCPListen:         cfg.MCP.Listen,
		AppName:           config.AppName,
		AppVersion:        Version,
		BRServer:          cfg.BRServer,
		BRServerDirect:    cfg.BRServerDirect,
		PayScheme:         cfg.PayScheme,
		ProxyAddr:         cfg.Proxy,
		ProxyUser:         cfg.ProxyUser,
		ProxyPass:         cfg.ProxyPass,
		TorIsolation:      cfg.TorIsolation,
		CircuitLimit:      cfg.CircuitLimit,
		DB:                db,
		DcrlndTLSCert:     cfg.Dcrlnd.TLSCertPath,
		DcrlndMacaroon:    cfg.Dcrlnd.MacaroonPath,
		DcrlndRPCHost:     cfg.Dcrlnd.RPCHost,
		ReplayMsgLogsRoot: filepath.Join(cfg.DataDir, "replaymsglog"),
		UploadDir:         filepath.Join(cfg.DataDir, "uploads"),
		MsgsRoot:          idPaths.MsgsRoot,
		EmbedsRoot:        idPaths.EmbedsRoot,
		SeederCachePath:   filepath.Join(cfg.DataDir, "seeder-cache.json"),
		PagesDir:          filepath.Join(cfg.DataDir, "pages"),
		DataDir:           cfg.DataDir,
		AppDataDir:        cfg.AppDataDir,
		StoreEnabled:      cfg.SimpleStore.Enabled,
		StoreDir:          filepath.Join(cfg.DataDir, "store"),
		StorePayType:      cfg.SimpleStore.PayType,
		StoreAccount:      cfg.SimpleStore.Account,
		StoreShipCharge:   cfg.SimpleStore.ShipCharge,
	})
	if errors.Is(err, setup.ErrRestorePending) {
		brlog.BRCD.Infof("Restore staged; exiting for supervisor relaunch")
		return nil
	}
	if errors.Is(err, runtime.ErrRestartRequested) {
		brlog.BRCD.Infof("Settings change; exiting for supervisor relaunch")
		return nil
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	brlog.BRCD.Infof("shutting down")
	return nil
}

func ensureCerts(cfg *config.Config) (certgen.Triplet, error) {
	certDir := filepath.Join(cfg.DataDir, "rpc")
	certs := certgen.PathsIn(certDir)
	present, err := certs.AllPresent()
	if err != nil {
		return certs, fmt.Errorf("check certs: %w", err)
	}
	if !present {
		brlog.BRCD.Infof("Generating mTLS cert triplet at %s", certDir)
		if err := certs.Generate(certHosts(cfg)); err != nil {
			return certs, fmt.Errorf("generate certs: %w", err)
		}
		return certs, nil
	}
	renewed, err := certs.RenewFor(certHosts(cfg), listenHosts(cfg), time.Now())
	if err != nil {
		return certs, fmt.Errorf("renew certs: %w", err)
	}
	if len(renewed) > 0 {
		brlog.BRCD.Infof("Renewed RPC certificates: %s", strings.Join(renewed, ", "))
	}
	return certs, nil
}

func certHosts(cfg *config.Config) []string {
	hosts := []string{"localhost", "127.0.0.1", "::1"}
	if h, err := os.Hostname(); err == nil {
		hosts = append(hosts, h)
	}
	return uniqueHosts(append(hosts, listenHosts(cfg)...))
}

// listenHosts returns the hosts of the configured listen addresses. A server
// certificate that lacks one of them is issued again; the automatic names in
// certHosts never force that.
func listenHosts(cfg *config.Config) []string {
	var hosts []string
	for _, addr := range append(append([]string{}, cfg.ClientRPC.Listen...), cfg.Status.Listen) {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = strings.Trim(addr, "[]")
		}
		hosts = append(hosts, host)
	}
	return uniqueHosts(hosts)
}

func uniqueHosts(in []string) []string {
	seen := make(map[string]struct{})
	var hosts []string
	for _, h := range in {
		h = strings.TrimSpace(h)
		if h == "" || h == "0.0.0.0" || h == "::" {
			continue
		}
		if _, dup := seen[h]; dup {
			continue
		}
		seen[h] = struct{}{}
		hosts = append(hosts, h)
	}
	return hosts
}
