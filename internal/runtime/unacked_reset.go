// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/decred/slog"
)

// errUnackedResetNoContact reports a contact that no longer exists; its entry
// is dropped from the marker.
var errUnackedResetNoContact = errors.New("contact not found")

// runUnackedKXReset resets the session with every contact listed in the
// marker once the server session is up, then exits. A removed unacknowledged
// message leaves the contact waiting for it, so nothing sent afterwards
// arrives until the session is reset. Contacts whose reset could not be
// initiated stay in the marker for the next start.
func runUnackedKXReset(ctx context.Context, tracker *Tracker, markerPath string,
	reset func(clientintf.UserID) (nick string, err error),
	notes *notificationStore, log slog.Logger) error {

	data, err := os.ReadFile(markerPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Warnf("Read unacked reset marker: %v", err)
		}
		return nil
	}
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for tracker.Get().Stage != StageReady {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}

	var pending []string
	seen := make(map[string]bool)
	for _, line := range strings.Fields(string(data)) {
		if seen[line] {
			continue
		}
		seen[line] = true
		var uid clientintf.UserID
		if err := uid.FromString(line); err != nil {
			continue
		}
		nick, err := reset(uid)
		switch {
		case errors.Is(err, errUnackedResetNoContact):
			log.Infof("Contact %s of a removed unacked message is gone", uid)
		case err != nil:
			log.Errorf("Session reset with %s after a removed unacked message: %v; will retry on next start", uid, err)
			pending = append(pending, line)
		default:
			log.Infof("Initiated session reset with %s after a removed unacked message", uid)
			if notes != nil {
				notes.add("warn", "Message to "+nick+" was lost",
					fmt.Sprintf("A message to %s was interrupted by a restart and could not be delivered. "+
						"The session was reset. A file that was being sent has to be sent again.", nick),
					uid.String())
			}
		}
	}
	if len(pending) == 0 {
		if err := os.Remove(markerPath); err != nil {
			log.Warnf("Remove unacked reset marker: %v", err)
		}
		return nil
	}
	if err := atomicWriteFile(markerPath, []byte(strings.Join(pending, "\n")+"\n"), 0o600); err != nil {
		log.Warnf("Rewrite unacked reset marker: %v", err)
	}
	return nil
}
