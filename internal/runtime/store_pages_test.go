// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/companyzero/bisonrelay/client/resources/simplestore"
	"github.com/decred/slog"
)

type failingReader struct {
	sent bool
}

func (f *failingReader) Read(p []byte) (int, error) {
	if !f.sent {
		f.sent = true
		n := copy(p, "partial-data")
		return n, nil
	}
	return 0, errors.New("simulated stream abort")
}

func TestIsStoreImageSlotCleaned(t *testing.T) {
	for _, slot := range []string{
		"banner.jpg",
		"//banner.jpg",
		"a/../banner.jpg",
		"covers/sku1.html",
		"a/../covers/sku1.html",
		"./covers/item.svg",
	} {
		if !isStoreImageSlot(slot) {
			t.Errorf("isStoreImageSlot(%q) = false, want true", slot)
		}
	}
	if isStoreImageSlot("downloads/book.pdf") {
		t.Error("downloads/book.pdf should not be an image slot")
	}
}

func TestStoreProductsOrdersFilesAndSymlinkContainment(t *testing.T) {
	storeDir := t.TempDir()
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctrl := &storeController{
		prov:     &switchableProvider{},
		remote:   newRemoteProvider(slog.Disabled, nil, 0),
		storeDir: storeDir,
		modeFile: filepath.Join(t.TempDir(), "store-mode.json"),
		mode:     storeMode{Mode: hostModeOff},
	}

	// Bad extra.toml must fail listProducts/saveProduct without deleting extra.toml.
	prodDir := ctrl.productsDir()
	if err := os.MkdirAll(prodDir, 0o700); err != nil {
		t.Fatal(err)
	}
	badTOML := filepath.Join(prodDir, "extra.toml")
	if err := os.WriteFile(badTOML, []byte("not = [valid toml"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.saveProduct(storeProduct{SKU: "item1", Title: "Item", Price: 5}, true); err == nil {
		t.Fatal("expected error when extra.toml is malformed")
	}
	if _, err := os.Stat(badTOML); err != nil {
		t.Fatalf("extra.toml was deleted despite parse failure: %v", err)
	}
	_ = os.Remove(badTOML)

	// Negative / NaN / Inf prices rejected.
	for _, badPrice := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if err := ctrl.saveProduct(storeProduct{SKU: "badp", Title: "Bad", Price: badPrice}, true); err == nil {
			t.Errorf("saveProduct accepted invalid price %v", badPrice)
		}
	}

	// saveStoreFile removes partial file on error and preserves existing on overwrite=true.
	if _, err := ctrl.saveStoreFile("goods/fail.bin", false, &failingReader{}); err == nil {
		t.Fatal("expected saveStoreFile failure")
	}
	if _, err := os.Stat(filepath.Join(storeDir, "goods", "fail.bin")); !os.IsNotExist(err) {
		t.Fatal("partial file left behind after failed saveStoreFile")
	}
	if _, err := ctrl.saveStoreFile("goods/keep.bin", false, strings.NewReader("good-bytes")); err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.saveStoreFile("goods/keep.bin", true, &failingReader{}); err == nil {
		t.Fatal("expected overwrite saveStoreFile failure")
	}
	gotKeep, err := os.ReadFile(filepath.Join(storeDir, "goods", "keep.bin"))
	if err != nil || string(gotKeep) != "good-bytes" {
		t.Fatalf("existing file damaged after failed overwrite: got %q err=%v", gotKeep, err)
	}

	// openStoreFile streams regular file and refuses symlinked parent directory.
	f, fi, _, err := ctrl.openStoreFile("goods/keep.bin")
	if err != nil {
		t.Fatalf("openStoreFile: %v", err)
	}
	b, _ := io.ReadAll(f)
	_ = f.Close()
	if string(b) != "good-bytes" || fi.Size() != int64(len("good-bytes")) {
		t.Fatalf("openStoreFile content=%q size=%d", b, fi.Size())
	}

	if err := os.Symlink(outside, filepath.Join(storeDir, "symdir")); err == nil {
		if _, _, _, err := ctrl.openStoreFile("symdir/secret.txt"); err == nil {
			t.Error("openStoreFile escaped via parent symlink")
		}
		if _, err := ctrl.saveStoreFile("symdir/pwn.txt", true, strings.NewReader("x")); err == nil {
			t.Error("saveStoreFile escaped via parent symlink")
		}
		if err := ctrl.deleteStoreFile("symdir/secret.txt"); err == nil {
			t.Error("deleteStoreFile escaped via parent symlink")
		}
	}

	// DockResources / UndockResources atomic invariant under concurrency.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch := make(chan resourceRequestEvent, 1)
			if ctrl.DockResources(ch) {
				ctrl.UndockResources(ch)
			}
		}()
	}
	wg.Wait()
	ctrl.dockMu.Lock()
	ctrl.prov.mu.RLock()
	mismatch := ctrl.remote.docked() != (ctrl.prov.override != nil)
	ctrl.prov.mu.RUnlock()
	ctrl.dockMu.Unlock()
	if mismatch {
		t.Fatal("DockResources/UndockResources broke docked == (override != nil) invariant")
	}

	// handleStoreMode rejects unknown mode, pay_type, and negative ship_charge.
	srv := &StatusServer{}
	srv.SetStoreController(ctrl)
	for _, body := range []string{
		`{"mode":"stores"}`,
		`{"mode":"store","pay_type":"on-chain"}`,
		`{"mode":"store","pay_type":"ln","ship_charge":-5}`,
	} {
		rec := httptest.NewRecorder()
		srv.handleStoreMode(rec, httptest.NewRequest(http.MethodPost, "/store/mode", strings.NewReader(body)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("POST /store/mode %s: status %d, want 400", body, rec.Code)
		}
	}
	if ctrl.Mode().Mode != hostModeOff {
		t.Fatalf("mode mutated after invalid requests: %+v", ctrl.Mode())
	}
}

func TestPagesLocalHandlersRefuseParentSymlink(t *testing.T) {
	pagesDir := t.TempDir()
	outside := t.TempDir()
	secret := filepath.Join(outside, "note.md")
	if err := os.WriteFile(secret, []byte("outside-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(pagesDir, "linked")); err != nil {
		t.Skipf("symlinks unsupported: %v", err)
	}

	s := &StatusServer{PagesDir: pagesDir}
	recRead := httptest.NewRecorder()
	s.handlePagesLocalFile(recRead, httptest.NewRequest(http.MethodGet, "/pages/local/file?name=linked/note.md", nil))
	if recRead.Code == http.StatusOK {
		t.Fatalf("handlePagesLocalFile leaked file through parent symlink: %s", recRead.Body.String())
	}

	recSave := httptest.NewRecorder()
	s.handlePagesLocalSave(recSave, httptest.NewRequest(http.MethodPost, "/pages/local/save", strings.NewReader(`{"name":"linked/note.md","content":"overwritten"}`)))
	if recSave.Code == http.StatusNoContent {
		t.Fatal("handlePagesLocalSave wrote through parent symlink")
	}
	got, _ := os.ReadFile(secret)
	if string(got) != "outside-secret" {
		t.Fatalf("outside file was modified via symlink: %q", got)
	}

	recDel := httptest.NewRecorder()
	s.handlePagesLocalDelete(recDel, httptest.NewRequest(http.MethodPost, "/pages/local/delete", strings.NewReader(`{"name":"linked/note.md"}`)))
	if recDel.Code == http.StatusNoContent {
		t.Fatal("handlePagesLocalDelete deleted through parent symlink")
	}
}

func TestPagesEventMatchesRejectsMismatchedNonZeroTag(t *testing.T) {
	uidHex := strings.Repeat("aa", 32)
	path := []string{"index.md"}

	mismatch := NotifEvent{
		Type: pagesEventType,
		Payload: map[string]any{
			"uid":             uidHex,
			"tag":             uint64(10),
			"path":            path,
			"async_target_id": "",
		},
	}
	if pagesEventMatches(mismatch, uidHex, 11, path, "") {
		t.Fatal("pagesEventMatches matched event carrying non-zero mismatched tag 10 for wantTag 11")
	}

	exact := NotifEvent{
		Type: pagesEventType,
		Payload: map[string]any{
			"uid":             uidHex,
			"tag":             uint64(11),
			"path":            []string{"other.md"},
			"async_target_id": "",
		},
	}
	if !pagesEventMatches(exact, uidHex, 11, path, "") {
		t.Fatal("pagesEventMatches did not match exact tag 11")
	}

	bundled := NotifEvent{
		Type: pagesEventType,
		Payload: map[string]any{
			"uid":             uidHex,
			"tag":             uint64(0),
			"path":            path,
			"async_target_id": "",
		},
	}
	if !pagesEventMatches(bundled, uidHex, 11, path, "") {
		t.Fatal("pagesEventMatches did not fall through to path match for tag-0 bundled reply")
	}
}

func TestStoreControllerRejectsUnsafeRestoredPagesAndStore(t *testing.T) {
	outside := t.TempDir()
	secret := filepath.Join(outside, "admin.macaroon")
	if err := os.WriteFile(secret, []byte("SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Case 1: pages dir containing unsafe localfilename= embed must fail to activate.
	pagesDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(pagesDir, "index.md"), []byte(`--embed[localfilename=`+secret+`]--`), 0o600); err != nil {
		t.Fatal(err)
	}
	prov := &switchableProvider{}
	ctrl := &storeController{
		prov:     prov,
		remote:   newRemoteProvider(slog.Disabled, nil, time.Second),
		pagesDir: pagesDir,
		storeDir: filepath.Join(t.TempDir(), "store"),
		modeFile: filepath.Join(t.TempDir(), "store-mode.json"),
		logFn:    func(string) slog.Logger { return slog.Disabled },
		rootCtx:  context.Background(),
		mode:     storeMode{Mode: hostModeOff},
	}
	if err := ctrl.SetMode(storeMode{Mode: hostModePages}); err == nil {
		t.Fatal("SetMode(pages) accepted poisoned index.md with out-of-root localfilename")
	}
	if prov.active != nil {
		t.Fatal("provider was bound despite failed pages validation")
	}

	// Case 2: pages dir containing a symlink must fail to activate.
	pagesSym := t.TempDir()
	if err := os.WriteFile(filepath.Join(pagesSym, "index.md"), []byte("# clean\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(pagesSym, "link")); err == nil {
		ctrl.pagesDir = pagesSym
		if err := ctrl.SetMode(storeMode{Mode: hostModePages}); err == nil {
			t.Fatal("SetMode(pages) accepted pages dir containing symlink")
		}
	}

	// Case 3: store dir with poisoned static/*.tmpl must fail to activate.
	storeDir := filepath.Join(t.TempDir(), "store")
	if err := simplestore.WriteTemplate(storeDir); err != nil {
		t.Fatal(err)
	}
	staticDir := filepath.Join(storeDir, "static")
	if err := os.MkdirAll(staticDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staticDir, "leak.tmpl"), []byte(`--embed[localfilename=`+secret+`]--`), 0o600); err != nil {
		t.Fatal(err)
	}
	ctrl.storeDir = storeDir
	if err := ctrl.SetMode(storeMode{Mode: hostModeStore, PayType: "onchain"}); err == nil {
		t.Fatal("SetMode(store) accepted poisoned static/leak.tmpl")
	}
	_ = os.Remove(filepath.Join(staticDir, "leak.tmpl"))

	// Case 4: store dir with poisoned products.toml sendfilename (absolute or
	// relative traversal) must fail.
	prodPath := filepath.Join(storeDir, "products", "poison.toml")
	for _, badSend := range []string{secret, "../../../etc/passwd"} {
		if err := os.WriteFile(prodPath, []byte(fmt.Sprintf("[[products]]\ntitle = \"p\"\nsku = \"p1\"\nprice = 1.0\nsendfilename = %q\n", badSend)), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := ctrl.SetMode(storeMode{Mode: hostModeStore, PayType: "onchain"}); err == nil {
			t.Fatalf("SetMode(store) accepted poisoned product sendfilename %q", badSend)
		}
	}
	_ = os.Remove(prodPath)

	// Case 5: store dir with poisoned order snapshot sendfilename must fail.
	ordDir := filepath.Join(storeDir, "orders", strings.Repeat("aa", 32))
	if err := os.MkdirAll(ordDir, 0o700); err != nil {
		t.Fatal(err)
	}
	ord := &simplestore.Order{
		ID: 1,
		Cart: simplestore.Cart{
			Items: []*simplestore.CartItem{
				{Product: &simplestore.Product{SKU: "p1", SendFilename: secret}},
			},
		},
	}
	rawOrd, err := json.Marshal(ord)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ordDir, "order-00000001.json"), rawOrd, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.SetMode(storeMode{Mode: hostModeStore, PayType: "onchain"}); err == nil {
		t.Fatal("SetMode(store) accepted poisoned order snapshot sendfilename")
	}
}

func TestStoreControllerLoadModeAndSeederCacheBackupCorrupt(t *testing.T) {
	dir := t.TempDir()
	modePath := filepath.Join(dir, "store-mode.json")
	if err := os.WriteFile(modePath, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctrl := newStoreController(context.Background(), &switchableProvider{}, nil, nil, nil, nil,
		func(string) slog.Logger { return slog.Disabled },
		filepath.Join(dir, "pages"), filepath.Join(dir, "store"), storeMode{Mode: hostModePages})
	if ctrl.Mode().Mode != hostModePages {
		t.Fatalf("mode = %q, want fallback pages", ctrl.Mode().Mode)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "store-mode.json.corrupt.*"))
	if len(matches) != 1 {
		t.Fatalf("expected store-mode corrupt backup, got %v", matches)
	}

	seederPath := filepath.Join(dir, "seeder.json")
	if err := os.WriteFile(seederPath, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = newSeederCache(seederPath, slog.Disabled)
	sMatches, _ := filepath.Glob(filepath.Join(dir, "seeder.json.corrupt.*"))
	if len(sMatches) != 1 {
		t.Fatalf("expected seeder corrupt backup, got %v", sMatches)
	}
}

func TestStoreControllerSetModeRollsBackOnSaveModeError(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	prov := &switchableProvider{}
	ctrl := &storeController{
		prov:     prov,
		logFn:    func(string) slog.Logger { return slog.Disabled },
		pagesDir: filepath.Join(dir, "pages"),
		storeDir: filepath.Join(dir, "store"),
		modeFile: filepath.Join(blocker, "store-mode.json"),
		rootCtx:  context.Background(),
		mode:     storeMode{Mode: hostModeOff},
	}

	if err := ctrl.SetMode(storeMode{Mode: hostModePages}); err == nil {
		t.Fatal("SetMode succeeded despite unwritable modeFile")
	}
	if got := ctrl.Mode().Mode; got != hostModeOff {
		t.Fatalf("ctrl.Mode() after failed saveMode = %q, want %q", got, hostModeOff)
	}
	prov.mu.RLock()
	active := prov.active
	prov.mu.RUnlock()
	if active != nil {
		t.Fatal("switchableProvider.active remained non-nil after failed saveMode")
	}
}
