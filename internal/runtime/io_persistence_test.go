// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/companyzero/bisonrelay/client"
	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/companyzero/bisonrelay/rpc"
	"github.com/decred/slog"

	"github.com/karamble/brclientd/internal/identity"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDecodeJSONRejectsOversizedBody(t *testing.T) {
	big := `{"x":"` + strings.Repeat("a", 256) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(big))
	rec := httptest.NewRecorder()
	var dst map[string]string
	if err := decodeJSON(rec, req, 64, &dst); err == nil {
		t.Fatal("expected MaxBytesError for oversized JSON body")
	}
}

func TestParseMinAtomsQuery(t *testing.T) {
	if got, err := parseMinAtomsQuery(""); err != nil || got != 0 {
		t.Fatalf("empty: got %d err=%v, want 0 nil", got, err)
	}
	if got, err := parseMinAtomsQuery("12345"); err != nil || got != 12345 {
		t.Fatalf("valid: got %d err=%v, want 12345 nil", got, err)
	}
	for _, bad := range []string{"-1", "100.5", "abc", fmt.Sprintf("%d", int64(math.MaxInt64))} {
		if got, err := parseMinAtomsQuery(bad); err == nil {
			t.Errorf("parseMinAtomsQuery(%q) = %d, want error", bad, got)
		}
	}
}

func TestBuildAddInvoiceReqPreservesMemoAndBoundsLength(t *testing.T) {
	req, err := buildAddInvoiceReq(mintInvoiceReq{AmountAtoms: 1234, Memo: "Order #42"})
	if err != nil {
		t.Fatalf("buildAddInvoiceReq: %v", err)
	}
	if req.ValueMAtoms != 1234000 || req.Memo != "Order #42" {
		t.Fatalf("got ValueMAtoms=%d Memo=%q, want 1234000 and 'Order #42'", req.ValueMAtoms, req.Memo)
	}
	if _, err := buildAddInvoiceReq(mintInvoiceReq{AmountAtoms: 100, Memo: strings.Repeat("x", maxInvoiceMemoBytes+1)}); err == nil {
		t.Fatal("expected error for oversized memo")
	}
	if _, err := buildAddInvoiceReq(mintInvoiceReq{AmountAtoms: 0, Memo: "ok"}); err == nil {
		t.Fatal("expected error for non-positive amountAtoms")
	}
}

func TestDownloadCapTrackerExpiresOnTake(t *testing.T) {
	tr := newDownloadCapTracker()
	tr.set("u1", "f1", 500)
	tr.mu.Lock()
	e := tr.m[downloadCapKey("u1", "f1")]
	e.at = time.Now().Add(-downloadCapTTL - time.Minute)
	tr.m[downloadCapKey("u1", "f1")] = e
	tr.mu.Unlock()

	if got := tr.take("u1", "f1"); got != 0 {
		t.Fatalf("expired cap returned %d, want 0", got)
	}
}

func TestBRSettingsValidationConcurrencyAndCorruptGuard(t *testing.T) {
	dir := t.TempDir()
	store := newBRSettingsStore(dir, slog.Disabled)

	// Out-of-range settings rejected without writing settings.json.
	badComp := 99
	if err := store.applyBehavior(brBehaviorUpdate{CompressLevel: &badComp}); !errors.Is(err, errInvalidBehaviorSetting) {
		t.Fatalf("compressLevel=99 err = %v, want errInvalidBehaviorSetting", err)
	}
	negRec := -5
	if err := store.applyBehavior(brBehaviorUpdate{ReconnectSecs: &negRec}); !errors.Is(err, errInvalidBehaviorSetting) {
		t.Fatalf("reconnectSecs=-5 err = %v, want errInvalidBehaviorSetting", err)
	}

	// Concurrent partial updates must not lose each other or corrupt JSON.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		off := false
		if err := store.applyBehavior(brBehaviorUpdate{ExchangeRates: &off}); err != nil {
			t.Errorf("update 1: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		lvl := 6
		if err := store.applyBehavior(brBehaviorUpdate{CompressLevel: &lvl}); err != nil {
			t.Errorf("update 2: %v", err)
		}
	}()
	wg.Wait()
	b := store.behavior()
	if b.ExchangeRates != false || b.CompressLevel != 6 {
		t.Fatalf("lost concurrent update: ExchangeRates=%v CompressLevel=%d", b.ExchangeRates, b.CompressLevel)
	}

	// Corrupt settings.json must cause applyBehavior to fail rather than wipe overrides.
	if err := os.WriteFile(store.path, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	lvl := 7
	if err := store.applyBehavior(brBehaviorUpdate{CompressLevel: &lvl}); err == nil {
		t.Fatal("applyBehavior silently overwrote corrupt settings.json")
	}
}

func TestHandleBehaviorConcurrentTogglesKeepSavedAndRatesConsistent(t *testing.T) {
	store := newBRSettingsStore(t.TempDir(), slog.Disabled)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Brief delay on fetcher exit widens the window that unserialized
	// applyBehavior + rates.Set calls used to race on.
	var clears atomic.Int32
	rs := newRatesSwitch(ctx, func(rctx context.Context) {
		<-rctx.Done()
		time.Sleep(time.Millisecond)
	}, func() { clears.Add(1) })
	rs.Set(true)
	defer rs.Set(false)

	srv := &StatusServer{
		Log:      slog.Disabled,
		Settings: store,
	}
	srv.SetRatesSwitch(rs)

	for round := 0; round < 5; round++ {
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			wantOn := (i+round)%2 == 0
			go func(on bool) {
				defer wg.Done()
				body := fmt.Sprintf(`{"exchangeRates":%v}`, on)
				rec := httptest.NewRecorder()
				srv.handleBehavior(rec, httptest.NewRequest(http.MethodPost, "/settings/behavior", strings.NewReader(body)))
				if rec.Code != http.StatusNoContent {
					t.Errorf("POST /settings/behavior status = %d: %s", rec.Code, rec.Body.String())
				}
			}(wantOn)
		}
		wg.Wait()

		saved := srv.Settings.behavior().ExchangeRates
		effective := srv.ratesOn()
		if saved != effective {
			t.Fatalf("round %d: saved exchangeRates=%v != live ratesOn()=%v", round, saved, effective)
		}
	}
	if clears.Load() == 0 {
		t.Fatal("ratesSwitch was never disabled during concurrent toggle test (vacuous test)")
	}
}

func TestContactGroupsCorruptBackupAndBatchSweep(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "groups.json")
	if err := os.WriteFile(path, []byte("{broken-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	g := newContactGroupsStore(dir, slog.Disabled)
	matches, _ := filepath.Glob(filepath.Join(dir, "groups.json.corrupt.*"))
	if len(matches) != 1 {
		t.Fatalf("expected corrupt backup file, found %v", matches)
	}

	// Batch archive + prune writes once and preserves manual assignments.
	if err := g.assign("manual", archivedGroupID, true); err != nil {
		t.Fatal(err)
	}
	if err := g.assign("removed", archivedGroupID, false); err != nil {
		t.Fatal(err)
	}
	archived := g.autoArchiveBatch([]string{"stale1", "stale2", "manual"}, map[string]bool{
		"manual": true, "stale1": true, "stale2": true,
	})
	if len(archived) != 2 {
		t.Fatalf("archived = %v, want 2 contacts", archived)
	}
	snap := g.snapshot()
	if _, exists := snap.Contacts["removed"]; exists {
		t.Fatal("removed contact was not pruned")
	}
	if !snap.Contacts["manual"].Pinned {
		t.Fatal("manual assignment was overwritten")
	}
}

func TestContactGroupsStoreRollsBackOnPersistError(t *testing.T) {
	dir := t.TempDir()
	store := newContactGroupsStore(filepath.Join(dir, "groups.json"), slog.Disabled)

	g1, err := store.createGroup("Friends")
	if err != nil {
		t.Fatalf("createGroup: %v", err)
	}
	if err := store.setAutoArchiveDays(30); err != nil {
		t.Fatalf("setAutoArchiveDays: %v", err)
	}
	const uid1 = "1111111111111111111111111111111111111111111111111111111111111111"
	const uid2 = "2222222222222222222222222222222222222222222222222222222222222222"
	if err := store.assign(uid1, g1.ID, false); err != nil {
		t.Fatalf("assign: %v", err)
	}

	// Point persistence beneath a regular file so atomicWriteFile's MkdirAll
	// fails with ENOTDIR deterministically regardless of process privileges.
	blocker := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	store.path = filepath.Join(blocker, "groups.json")

	if err := store.setAutoArchiveDays(90); err == nil {
		t.Fatal("setAutoArchiveDays succeeded on unwritable path")
	}
	if got := store.autoArchiveDays(); got != 30 {
		t.Fatalf("autoArchiveDays after failed persist = %d, want 30", got)
	}

	if err := store.assign(uid1, "", false); err == nil {
		t.Fatal("assign(clear) succeeded on unwritable path")
	}
	if got := store.snapshot().Contacts[uid1].Group; got != g1.ID {
		t.Fatalf("uid1 group after failed unassign = %q, want %q", got, g1.ID)
	}

	if err := store.assign(uid2, archivedGroupID, true); err == nil {
		t.Fatal("assign(new) succeeded on unwritable path")
	}
	if _, exists := store.snapshot().Contacts[uid2]; exists {
		t.Fatal("uid2 remained assigned after failed persist")
	}

	if err := store.renameGroup(g1.ID, "Renamed"); err == nil {
		t.Fatal("renameGroup succeeded on unwritable path")
	}
	if snap := store.snapshot(); len(snap.Groups) != 1 || snap.Groups[0].Name != "Friends" {
		t.Fatalf("groups after failed rename = %+v, want [Friends]", snap.Groups)
	}

	if err := store.deleteGroup(g1.ID); err == nil {
		t.Fatal("deleteGroup succeeded on unwritable path")
	}
	snap := store.snapshot()
	if len(snap.Groups) != 1 || snap.Groups[0].ID != g1.ID || snap.Groups[0].Name != "Friends" {
		t.Fatalf("groups after failed delete = %+v, want [Friends]", snap.Groups)
	}
	if got := snap.Contacts[uid1].Group; got != g1.ID {
		t.Fatalf("uid1 assignment after failed deleteGroup = %q, want %q", got, g1.ID)
	}
}

func TestGroupsSweeperWaitsForAddressBookLoaded(t *testing.T) {
	dataDir := t.TempDir()
	db, err := identity.OpenDB(identity.PathsIn(dataDir), slog.Disabled)
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(client.Config{
		DB:        db,
		PayClient: clientintf.FreePaymentClient{},
		Dialer: func(context.Context) (clientintf.Conn, *tls.ConnectionState, error) {
			return nil, nil, errors.New("offline")
		},
		DialFunc: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("offline")
		},
		Logger: func(string) slog.Logger { return slog.Disabled },
	})
	if err != nil {
		t.Fatal(err)
	}

	groups := newContactGroupsStore(dataDir, slog.Disabled)
	if err := groups.assign("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", archivedGroupID, true); err != nil {
		t.Fatal(err)
	}

	// Because c.Run has not been called, c.AddressBookLoaded() never closes.
	// groupsSweeper must block until ctx cancels without running a sweep that
	// would prune the persisted contact assignment.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := groupsSweeper(ctx, c, groups, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("groupsSweeper err = %v, want DeadlineExceeded", err)
	}
	snap := groups.snapshot()
	if _, ok := snap.Contacts["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]; !ok {
		t.Fatal("groupsSweeper pruned persisted contact assignment before AddressBookLoaded")
	}
}

func TestSeederCacheClaimQueryConcurrent(t *testing.T) {
	c := newSeederCache(filepath.Join(t.TempDir(), "seeder.json"), slog.Disabled)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c.claimQuery() {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("claimQuery winners = %d, want 1", wins.Load())
	}
}

func TestCachedSeederDialerUsesSeederLiveURL(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/live" {
			http.NotFound(w, r)
			return
		}
		hits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"serverGroups": []map[string]any{
				{"isMaster": true, "online": true, "brserver": "127.0.0.1:19999"},
			},
		})
	}))
	defer srv.Close()

	var dialedRelay string
	sentinel := errors.New("stop-after-seeder")
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "127.0.0.1:19999" {
			dialedRelay = addr
			return nil, sentinel
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}

	d := cachedSeederDialer(srv.URL+"/", slog.Disabled, dial, filepath.Join(t.TempDir(), "seeder.json"))
	_, _, err := d(context.Background())
	if !errors.Is(err, sentinel) {
		t.Fatalf("dialer err = %v, want sentinel after resolving seeder", err)
	}
	if hits.Load() != 1 || dialedRelay != "127.0.0.1:19999" {
		t.Fatalf("hits=%d dialedRelay=%q, want 1 and 127.0.0.1:19999", hits.Load(), dialedRelay)
	}
}

func TestResolveHubPeerCustomSeederAndFiltersOffline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/live" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"serverGroups": []map[string]any{
				{"isMaster": true, "online": false, "lnd": "deadpub@offline:9735"},
				{"isMaster": true, "online": true, "lnd": "@missingpub:9735"},
				{"isMaster": true, "online": true, "lnd": "goodpub@custom.hub:9735"},
			},
		})
	}))
	defer srv.Close()

	pub, uri := resolveHubPeerURL(context.Background(), srv.Client(), seederLiveURL(srv.URL), false, slog.Disabled)
	if pub != "goodpub" || uri != "goodpub@custom.hub:9735" {
		t.Fatalf("got (%q, %q), want (goodpub, goodpub@custom.hub:9735)", pub, uri)
	}

	// Direct mode must skip seeder entirely and mark channel ready.
	tracker := NewTracker(slog.Disabled)
	if err := waitForChannelToHub(context.Background(), nil, tracker, nil, "127.0.0.1:1234", true, slog.Disabled); err != nil {
		t.Fatalf("brserverdirect gate failed: %v", err)
	}
}

func TestHandleResourceFulfillAllowsLargeBase64AndRejectsOversizedDecoded(t *testing.T) {
	prov := &switchableProvider{}
	rp := newRemoteProvider(slog.Disabled, nil, 2*time.Second)
	ctrl := &storeController{prov: prov, remote: rp}
	srv := &StatusServer{}
	srv.SetStoreController(ctrl)

	ch := make(chan resourceRequestEvent, 2)
	if !ctrl.DockResources(ch) {
		t.Fatal("DockResources failed")
	}
	defer ctrl.UndockResources(ch)

	// Valid payload near brMaxPayloadBytes whose JSON base64 form exceeds brMaxPayloadBytes.
	largeData := bytes.Repeat([]byte("A"), int(brMaxPayloadBytes)-1024)
	body, err := json.Marshal(resourceReply{ID: 42, Status: uint16(rpc.ResourceStatusOk), Data: largeData})
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(body)) <= brMaxPayloadBytes {
		t.Fatalf("expected base64 JSON len %d > brMaxPayloadBytes %d", len(body), brMaxPayloadBytes)
	}

	rc := make(chan resourceReply, 1)
	rp.mu.Lock()
	rp.pending[42] = rc
	rp.mu.Unlock()

	rec := httptest.NewRecorder()
	srv.handleResourceFulfill(rec, httptest.NewRequest(http.MethodPost, "/resources/fulfill", bytes.NewReader(body)))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("large valid reply status = %d (%s), want 204", rec.Code, rec.Body.String())
	}
	select {
	case got := <-rc:
		if !bytes.Equal(got.Data, largeData) {
			t.Fatalf("delivered data len = %d, want %d", len(got.Data), len(largeData))
		}
	default:
		t.Fatal("reply was not delivered to pending channel")
	}

	// Decoded payload exceeding brMaxPayloadBytes must be rejected with 413.
	tooBig := bytes.Repeat([]byte("B"), int(brMaxPayloadBytes)+1)
	bodyTooBig, err := json.Marshal(resourceReply{ID: 43, Data: tooBig})
	if err != nil {
		t.Fatal(err)
	}
	rec2 := httptest.NewRecorder()
	srv.handleResourceFulfill(rec2, httptest.NewRequest(http.MethodPost, "/resources/fulfill", bytes.NewReader(bodyTooBig)))
	if rec2.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized decoded reply status = %d, want 413", rec2.Code)
	}
}
