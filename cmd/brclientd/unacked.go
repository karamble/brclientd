// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package main

import (
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/rpc"
	"github.com/decred/slog"
)

// dropOversizedUnackedRMs removes the stored unacknowledged messages the
// client cannot queue at start. Its queue accepts rpc.MaxMsgSizeV0 until a
// server session raises the limit, and a refused message stops the client.
// A removed message leaves the session with its contact out of step, so the
// contact is written to markerPath first and the runtime resets that session
// once connected. It must run before the clientdb is opened.
func dropOversizedUnackedRMs(dbRoot, markerPath string, log slog.Logger) {
	limit := rpc.MaxMsgSizeForVersion(rpc.MaxMsgSizeV0)
	matches, _ := filepath.Glob(filepath.Join(dbRoot, "inbound", "*", "unackedrms", "*"))
	for _, name := range matches {
		fi, err := os.Stat(name)
		if err != nil || fi.Size() <= int64(limit) {
			continue
		}
		data, err := os.ReadFile(name)
		if err != nil {
			continue
		}
		var rm clientdb.UnackedRM
		if json.Unmarshal(data, &rm) != nil || uint(len(rm.Encrypted)) <= limit {
			continue
		}
		if err := appendLine(markerPath, rm.UID.String()); err != nil {
			log.Warnf("Note session reset for %s: %v", rm.UID, err)
			continue
		}
		if err := os.Remove(name); err != nil {
			log.Warnf("Remove oversized unacked message for %s: %v", rm.UID, err)
			continue
		}
		log.Warnf("Removed an unacked message of %d bytes for %s: over the %d byte limit at start",
			len(rm.Encrypted), rm.UID, limit)
	}
}

func appendLine(path, line string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(line + "\n"); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
