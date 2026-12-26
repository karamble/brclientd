// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"

)

type tarEntrySpec struct {
	name     string
	typeflag byte
	body     []byte
	mode     int64
}

func writeTarGz(t *testing.T, path string, entries []tarEntrySpec, truncateBytes int) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			if e.typeflag == tar.TypeDir {
				mode = 0o700
			} else {
				mode = 0o600
			}
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: e.typeflag,
			Mode:     mode,
			Size:     int64(len(e.body)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	if truncateBytes > 0 && truncateBytes < len(raw) {
		raw = raw[:len(raw)-truncateBytes]
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestExtractRestorePreservesDataDirOnFailure(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	if err := os.MkdirAll(filepath.Join(dataDir, "rpc"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "rpc", "rpc.cert"), []byte("keep-cert"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "existing.txt"), []byte("original-state"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Case 1: Entry 2 escapes root prefix after valid entry 1.
	badPrefixTar := filepath.Join(base, "bad-prefix.tar.gz")
	writeTarGz(t, badPrefixTar, []tarEntrySpec{
		{name: "/old/data", typeflag: tar.TypeDir},
		{name: "/old/data/ok.txt", typeflag: tar.TypeReg, body: []byte("partial")},
		{name: "/etc/passwd", typeflag: tar.TypeReg, body: []byte("nope")},
	}, 0)
	if err := extractRestore(badPrefixTar, dataDir); err == nil {
		t.Fatal("expected error for out-of-root entry")
	}

	// Case 2: Truncated gzip stream after valid entry 1.
	truncTar := filepath.Join(base, "truncated.tar.gz")
	writeTarGz(t, truncTar, []tarEntrySpec{
		{name: "/old/data", typeflag: tar.TypeDir},
		{name: "/old/data/ok.txt", typeflag: tar.TypeReg, body: bytes.Repeat([]byte("a"), 4096)},
	}, 20)
	if err := extractRestore(truncTar, dataDir); err == nil {
		t.Fatal("expected error for truncated archive")
	}

	got, err := os.ReadFile(filepath.Join(dataDir, "existing.txt"))
	if err != nil || string(got) != "original-state" {
		t.Fatalf("existing state lost after failed restore: got %q err=%v", got, err)
	}
	cert, err := os.ReadFile(filepath.Join(dataDir, "rpc", "rpc.cert"))
	if err != nil || string(cert) != "keep-cert" {
		t.Fatalf("rpc cert lost after failed restore: got %q err=%v", cert, err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "ok.txt")); !os.IsNotExist(err) {
		t.Fatalf("partial entry ok.txt leaked into dataDir")
	}
}

func TestExtractRestoreReplacesNonRPCAndKeepsRPC(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	if err := os.MkdirAll(filepath.Join(dataDir, "rpc"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "rpc", "rpc.cert"), []byte("instance-cert"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "stale.txt"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}

	tarPath := filepath.Join(base, "good.tar.gz")
	writeTarGz(t, tarPath, []tarEntrySpec{
		{name: "/src/data", typeflag: tar.TypeDir},
		{name: "/src/data/rpc/rpc.cert", typeflag: tar.TypeReg, body: []byte("backup-cert")},
		{name: "/src/data/db/state.json", typeflag: tar.TypeReg, body: []byte(`{"ok":true}`)},
	}, 0)

	if err := extractRestore(tarPath, dataDir); err != nil {
		t.Fatalf("extractRestore: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("stale.txt was not cleared on successful restore")
	}
	cert, err := os.ReadFile(filepath.Join(dataDir, "rpc", "rpc.cert"))
	if err != nil || string(cert) != "instance-cert" {
		t.Fatalf("rpc cert = %q, err=%v; want instance-cert preserved", cert, err)
	}
	state, err := os.ReadFile(filepath.Join(dataDir, "db", "state.json"))
	if err != nil || string(state) != `{"ok":true}` {
		t.Fatalf("restored state = %q, err=%v", state, err)
	}
}

func TestExtractEntryEnforcesSizeLimit(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	payload := bytes.Repeat([]byte("z"), 64)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "/root/big.bin",
		Typeflag: tar.TypeReg,
		Mode:     0o600,
		Size:     int64(len(payload)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	tr := tar.NewReader(&buf)
	hdr, err := tr.Next()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := extractEntry(tr, hdr, "/root", t.TempDir(), 32); err == nil {
		t.Fatal("expected error when entry exceeds remaining restore byte budget")
	}
}


func TestExtractRestoreClampsFileModesAndDataDir(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}

	tarPath := filepath.Join(base, "modes.tar.gz")
	writeTarGz(t, tarPath, []tarEntrySpec{
		{name: "/src/data", typeflag: tar.TypeDir, mode: 0o755},
		{name: "/src/data/db/readonly", typeflag: tar.TypeReg, body: []byte("ro"), mode: 0o444},
		{name: "/src/data/db/exec-only", typeflag: tar.TypeReg, body: []byte("xo"), mode: 0o100},
		{name: "/src/data/brclientd-settings.json", typeflag: tar.TypeReg, body: []byte(`{"token":"secret"}`), mode: 0o777},
	}, 0)

	if err := extractRestore(tarPath, dataDir); err != nil {
		t.Fatalf("extractRestore: %v", err)
	}
	if fi, err := os.Stat(dataDir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("dataDir perm = %v (err=%v), want 0700", fi.Mode().Perm(), err)
	}
	for _, rel := range []string{"db/readonly", "db/exec-only", "brclientd-settings.json"} {
		full := filepath.Join(dataDir, rel)
		fi, err := os.Stat(full)
		if err != nil {
			t.Fatalf("stat %s: %v", rel, err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("%s perm = %o, want 0600", rel, fi.Mode().Perm())
		}
		f, err := os.OpenFile(full, os.O_RDWR, 0)
		if err != nil {
			t.Errorf("%s not O_RDWR accessible after restore: %v", rel, err)
		} else {
			_ = f.Close()
		}
	}
}

func TestExtractRestoreStagesInsideDataDir(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores read-only parent directory mode")
	}
	base := t.TempDir()
	roParent := filepath.Join(base, "ro-parent")
	dataDir := filepath.Join(roParent, "data")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tarPath := filepath.Join(base, "backup.tar.gz")
	writeTarGz(t, tarPath, []tarEntrySpec{
		{name: "/src/data", typeflag: tar.TypeDir},
		{name: "/src/data/state.txt", typeflag: tar.TypeReg, body: []byte("restored")},
	}, 0)

	// Make parent read-only so staging can only succeed inside dataDir.
	if err := os.Chmod(roParent, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(roParent, 0o700) })

	if err := extractRestore(tarPath, dataDir); err != nil {
		t.Fatalf("extractRestore: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dataDir, "state.txt"))
	if err != nil || string(got) != "restored" {
		t.Fatalf("state.txt = %q (err=%v), want restored", got, err)
	}
	matches, _ := filepath.Glob(filepath.Join(dataDir, ".brclientd-restore-*"))
	if len(matches) != 0 {
		t.Fatalf("leftover restore staging dirs: %v", matches)
	}
}
