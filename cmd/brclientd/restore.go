// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package main

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/karamble/brclientd/internal/config"
	brlog "github.com/karamble/brclientd/internal/log"
	"github.com/karamble/brclientd/internal/setup"
)

// applyPendingRestore extracts a staged restore tarball into the data dir.
// It must run before anything opens the clientdb. A failed extraction parks
// the tarball under a .failed name and lets the boot continue, so a bad
// upload cannot crash-loop the daemon under its supervisor.
func applyPendingRestore(cfg *config.Config) error {
	staging := setup.StagingPath(cfg.AppDataDir)
	if _, err := os.Stat(staging); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat restore staging: %w", err)
	}
	brlog.BRCD.Infof("Restore backup found at %s; extracting into %s", staging, cfg.DataDir)
	if err := extractRestore(staging, cfg.DataDir); err != nil {
		failed := fmt.Sprintf("%s.failed.%d", staging, time.Now().Unix())
		brlog.BRCD.Errorf("Restore extraction failed: %v; staging file parked at %s", err, failed)
		if rerr := os.Rename(staging, failed); rerr != nil {
			brlog.BRCD.Errorf("Park staging file: %v", rerr)
		}
		return nil
	}
	if err := os.Remove(staging); err != nil {
		brlog.BRCD.Warnf("Remove staging file: %v", err)
	}
	// The restored ratchet state is older than what the network last saw,
	// so every session needs a KX reset initiated once the client connects.
	// The reset itself is fire-and-forget mailbox ping-pong handled by the
	// BR client; the marker only ensures the initiation pass runs once.
	marker := setup.KXResetMarkerPath(cfg.AppDataDir)
	stamp := time.Now().UTC().Format(time.RFC3339) + "\n"
	if err := os.WriteFile(marker, []byte(stamp), 0o600); err != nil {
		brlog.BRCD.Warnf("Write kx-reset marker: %v", err)
	}
	brlog.BRCD.Infof("Restore extracted; continuing boot with restored state")
	return nil
}

// Restore extraction bounds prevent a compressed archive from exhausting disk
// or inode capacity (gzip bomb) while staying generous for mature BR state
// directories containing embeds and shared-file downloads.
const (
	maxRestoreEntries    = 250_000
	maxRestoreFileBytes  = 5 << 30  // 5 GiB per file
	maxRestoreTotalBytes = 20 << 30 // 20 GiB total extracted
)

// extractRestore re-roots a client.Backup tarball into dataDir. Backup tar
// entries carry the original absolute paths with the walked root as the
// first entry, so that first entry is the prefix stripped from every other
// entry. The archive is extracted completely into a fresh sibling staging
// directory first and only swapped into dataDir once the entire gzip+tar
// stream finishes cleanly, so a truncated or malformed backup never wipes
// pre-existing state. The on-disk rpc/ cert dir is kept and rpc/ entries in
// the tar are skipped, so this instance's mTLS certs stay valid for the
// dashboard.
func extractRestore(staging, dataDir string) error {
	f, err := os.Open(staging)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("gzip: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)

	first, err := tr.Next()
	if err != nil {
		return fmt.Errorf("read first entry: %w", err)
	}
	prefix := strings.TrimSuffix(filepath.ToSlash(first.Name), "/")
	if prefix == "" {
		return errors.New("backup root entry has empty name")
	}

	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	// Best-effort tighten pre-existing dataDir mounts (e.g. 0o755 volume
	// roots) so top-level restored state files are not exposed to other users.
	_ = os.Chmod(dataDir, 0o700)

	// Stage inside dataDir so the final move is always a same-filesystem
	// atomic rename per top-level entry, even when dataDir is a mount point
	// inside a writable parent filesystem.
	stageDir, err := os.MkdirTemp(dataDir, ".brclientd-restore-*")
	if err != nil {
		return fmt.Errorf("create restore staging dir: %w", err)
	}
	defer os.RemoveAll(stageDir)
	stageBase := filepath.Base(stageDir)

	var (
		entryCount int
		totalBytes int64
	)
	for hdr := first; ; {
		entryCount++
		if entryCount > maxRestoreEntries {
			return fmt.Errorf("backup exceeds maximum entry count (%d)", maxRestoreEntries)
		}
		n, err := extractEntry(tr, hdr, prefix, stageDir, maxRestoreTotalBytes-totalBytes)
		if err != nil {
			return err
		}
		totalBytes += n
		hdr, err = tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read tar: %w", err)
		}
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("gzip trailer: %w", err)
	}

	// Archive validated and fully extracted; now replace non-rpc entries in
	// dataDir with the staged tree.
	entries, err := os.ReadDir(dataDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read data dir: %w", err)
	}
	for _, e := range entries {
		if e.Name() == "rpc" || e.Name() == stageBase {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dataDir, e.Name())); err != nil {
			return fmt.Errorf("clear data dir: %w", err)
		}
	}

	stagedEntries, err := os.ReadDir(stageDir)
	if err != nil {
		return fmt.Errorf("read staged dir: %w", err)
	}
	for _, e := range stagedEntries {
		if err := os.Rename(filepath.Join(stageDir, e.Name()), filepath.Join(dataDir, e.Name())); err != nil {
			return fmt.Errorf("move restored %s: %w", e.Name(), err)
		}
	}
	return nil
}

func extractEntry(tr *tar.Reader, hdr *tar.Header, prefix, dataDir string, remainingBytes int64) (int64, error) {
	name := filepath.ToSlash(hdr.Name)
	if name != prefix && !strings.HasPrefix(name, prefix+"/") {
		return 0, fmt.Errorf("entry %q outside backup root %q", hdr.Name, prefix)
	}
	rel := strings.TrimPrefix(strings.TrimPrefix(name, prefix), "/")
	if rel == "" {
		// The root entry itself; dataDir already exists.
		return 0, nil
	}
	clean := filepath.Clean(filepath.FromSlash(rel))
	if filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return 0, fmt.Errorf("unsafe path %q in backup", hdr.Name)
	}
	if clean == "rpc" || strings.HasPrefix(clean, "rpc"+string(os.PathSeparator)) {
		return 0, nil
	}
	dest := filepath.Join(dataDir, clean)
	switch hdr.Typeflag {
	case tar.TypeDir:
		return 0, os.MkdirAll(dest, 0o700)
	case tar.TypeReg:
		if hdr.Size < 0 || hdr.Size > maxRestoreFileBytes {
			return 0, fmt.Errorf("entry %q exceeds max file size (%d bytes)", hdr.Name, maxRestoreFileBytes)
		}
		limit := min(maxRestoreFileBytes, remainingBytes)
		if hdr.Size > limit {
			return 0, fmt.Errorf("backup exceeds max extracted size (%d bytes)", maxRestoreTotalBytes)
		}
		// MkdirAll instead of trusting dir-header ordering in the tar.
		if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
			return 0, err
		}
		// Always create restored state files with 0o600 rather than applying
		// untrusted tar header modes (0o444/0o100 would brick OpenDB after
		// restore; 0o666/0o777 would expose top-level secrets under 0o755 dirs).
		out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			return 0, err
		}
		n, err := io.Copy(out, io.LimitReader(tr, limit+1))
		if err != nil {
			out.Close()
			return 0, fmt.Errorf("write %s: %w", dest, err)
		}
		if n > limit {
			out.Close()
			return 0, fmt.Errorf("entry %q exceeds restore size limit", hdr.Name)
		}
		if err := out.Close(); err != nil {
			return 0, err
		}
		return n, nil
	default:
		// client.Backup only emits dirs and regular files; skip anything else.
		return 0, nil
	}
}
