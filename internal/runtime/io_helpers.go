// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/decred/slog"
)

const (
	// maxControlJSONBytes caps standard JSON control requests (settings,
	// filters, contacts, GC/RTDT actions, store products/orders).
	maxControlJSONBytes int64 = 1 << 20

	// maxMultipartUploadBytes caps multipart file uploads (/files/send,
	// /shared-files/add, /store/files/upload) so ParseMultipartForm cannot
	// spill unboundedly to disk.
	maxMultipartUploadBytes int64 = 1 << 30
)

// maxContentJSONBytes caps JSON requests that may carry full message, post,
// page, template, invite, or avatar payloads: base64 expansion over
// brMaxPayloadBytes plus 64 KiB for JSON envelope fields (matching
// handleResourceFulfill).
var maxContentJSONBytes = (brMaxPayloadBytes+2)/3*4 + (64 << 10)

// decodeJSON wraps r.Body with http.MaxBytesReader and decodes one JSON value
// into dst.
func decodeJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	return json.NewDecoder(r.Body).Decode(dst)
}

// atomicWriteFile writes data to path via a unique sibling temp file and
// atomic rename, creating parent directories if needed.
func atomicWriteFile(filePath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(filePath)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(perm); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, filePath); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

// rootAtomicWrite streams src into a unique temp file inside root (in the same
// directory as rel) and atomically renames it into place. Because every call
// goes through os.Root, neither parent directories nor existing leaf symlinks
// can redirect the write outside root.
func rootAtomicWrite(root *os.Root, rel string, src io.Reader, perm os.FileMode) error {
	dir := path.Dir(rel)
	if dir != "." {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return err
	}
	tmpBase := "." + path.Base(rel) + ".tmp-" + hex.EncodeToString(rnd[:])
	tmpRel := tmpBase
	if dir != "." {
		tmpRel = dir + "/" + tmpBase
	}
	f, err := root.OpenFile(tmpRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, src); err != nil {
		_ = f.Close()
		_ = root.Remove(tmpRel)
		return err
	}
	if err := f.Close(); err != nil {
		_ = root.Remove(tmpRel)
		return err
	}
	if err := root.Rename(tmpRel, rel); err != nil {
		_ = root.Remove(tmpRel)
		return err
	}
	return nil
}

// backupCorruptFile preserves an unparseable JSON state file under a
// .corrupt.<unix> name so a subsequent write never silently discards data the
// operator may need to inspect or recover.
func backupCorruptFile(filePath string, log slog.Logger) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return
	}
	backup := fmt.Sprintf("%s.corrupt.%d", filePath, time.Now().Unix())
	if err := atomicWriteFile(backup, data, 0o600); err != nil {
		if log != nil {
			log.Warnf("Failed to preserve corrupt %s: %v", filepath.Base(filePath), err)
		}
		return
	}
	if log != nil {
		log.Warnf("Corrupt %s backed up to %s", filepath.Base(filePath), filepath.Base(backup))
	}
}
