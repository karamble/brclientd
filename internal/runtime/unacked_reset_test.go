// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/decred/slog"
)

func TestRunUnackedKXReset(t *testing.T) {
	var ok, failing, gone clientintf.UserID
	ok[0], failing[0], gone[0] = 1, 2, 3
	dir := t.TempDir()
	marker := filepath.Join(dir, "marker")
	lines := ok.String() + "\n" + failing.String() + "\n" + gone.String() + "\n" + ok.String() + "\n"
	if err := os.WriteFile(marker, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	tracker := NewTracker(slog.Disabled)
	tracker.SetConnected(true)
	notes := newNotificationStore(dir, slog.Disabled)

	calls := make(map[clientintf.UserID]int)
	reset := func(uid clientintf.UserID) (string, error) {
		calls[uid]++
		switch uid {
		case failing:
			return "", errors.New("offline")
		case gone:
			return "", errUnackedResetNoContact
		}
		return "alice", nil
	}
	if err := runUnackedKXReset(context.Background(), tracker, marker, reset, notes, slog.Disabled); err != nil {
		t.Fatal(err)
	}

	if calls[ok] != 1 || calls[failing] != 1 || calls[gone] != 1 {
		t.Errorf("reset calls = %v, want one per contact", calls)
	}
	if got, _ := os.ReadFile(marker); string(got) != failing.String()+"\n" {
		t.Errorf("marker = %q, want only the contact whose reset failed", got)
	}
	got := notes.recent(10)
	if len(got) != 1 || got[0].UID != ok.String() {
		t.Errorf("notes = %+v, want one for the contact that was reset", got)
	}

	// A second pass with every reset succeeding removes the marker.
	if err := runUnackedKXReset(context.Background(), tracker, marker,
		func(clientintf.UserID) (string, error) { return "bob", nil }, notes, slog.Disabled); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Errorf("marker still there after a clean pass: %v", err)
	}
}
