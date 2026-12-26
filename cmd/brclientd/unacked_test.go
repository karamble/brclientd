// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/rpc"
	"github.com/decred/slog"
)

func TestDropOversizedUnackedRMs(t *testing.T) {
	limit := rpc.MaxMsgSizeForVersion(rpc.MaxMsgSizeV0)
	root := t.TempDir()
	write := func(user byte, size uint) string {
		var rm clientdb.UnackedRM
		rm.UID[0] = user
		rm.RV[0] = user
		rm.Encrypted = make([]byte, size)
		dir := filepath.Join(root, "inbound", rm.UID.String(), "unackedrms")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(rm)
		if err != nil {
			t.Fatal(err)
		}
		name := filepath.Join(dir, rm.RV.String())
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return name
	}
	fits := write(1, limit)
	oversized := write(2, limit+1)

	marker := filepath.Join(root, "marker")
	dropOversizedUnackedRMs(root, marker, slog.Disabled)

	if _, err := os.Stat(fits); err != nil {
		t.Errorf("message at the limit was removed: %v", err)
	}
	if _, err := os.Stat(oversized); !os.IsNotExist(err) {
		t.Errorf("oversized message is still there: %v", err)
	}
	var want clientdb.UnackedRM
	want.UID[0] = 2
	if got, _ := os.ReadFile(marker); string(got) != want.UID.String()+"\n" {
		t.Errorf("marker = %q, want the contact of the removed message", got)
	}
}
