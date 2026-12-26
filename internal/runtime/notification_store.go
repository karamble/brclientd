// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/decred/slog"
)

// brNote is one persisted daemon notification. The live notif bus only
// reaches subscribers connected at publish time; notes worth showing in the
// dashboard bell are also stored here so they survive the browser being
// closed (and daemon restarts).
type brNote struct {
	ID       int64     `json:"id"`
	TS       time.Time `json:"ts"`
	Severity string    `json:"severity"`
	Subject  string    `json:"subject"`
	Detail   string    `json:"detail"`
	UID      string    `json:"uid,omitempty"`
	Link     string    `json:"link,omitempty"`
}

const maxStoredNotes = 100

type notificationStore struct {
	mu    sync.Mutex
	path  string
	log   slog.Logger
	notes []brNote
	next  int64
}

func newNotificationStore(dataDir string, log slog.Logger) *notificationStore {
	s := &notificationStore{
		path: filepath.Join(dataDir, "notifications.json"),
		log:  log,
		next: 1,
	}
	data, err := os.ReadFile(s.path)
	if err == nil {
		if err := json.Unmarshal(data, &s.notes); err != nil {
			if log != nil {
				log.Warnf("Unable to parse notifications.json (resetting to empty): %v", err)
			}
			backupCorruptFile(s.path, log)
			s.notes = nil
		}
		for _, n := range s.notes {
			if n.ID >= s.next {
				s.next = n.ID + 1
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) && log != nil {
		log.Warnf("Unable to read notifications.json: %v", err)
	}
	return s
}

func (s *notificationStore) add(severity, subject, detail, uid string) {
	s.addLink(severity, subject, detail, uid, "")
}

// addLink is add with a dashboard route the bell can navigate to on click.
func (s *notificationStore) addLink(severity, subject, detail, uid, link string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notes = append(s.notes, brNote{
		ID:       s.next,
		TS:       time.Now(),
		Severity: severity,
		Subject:  subject,
		Detail:   detail,
		UID:      uid,
		Link:     link,
	})
	s.next++
	if len(s.notes) > maxStoredNotes {
		s.notes = s.notes[len(s.notes)-maxStoredNotes:]
	}
	s.persistLocked()
}

// persistLocked writes the current notes atomically to disk. Caller holds s.mu.
func (s *notificationStore) persistLocked() {
	data, err := json.MarshalIndent(s.notes, "", " ")
	if err != nil {
		if s.log != nil {
			s.log.Warnf("Marshal notifications.json: %v", err)
		}
		return
	}
	if err := atomicWriteFile(s.path, data, 0o600); err != nil && s.log != nil {
		s.log.Warnf("Persist notifications.json: %v", err)
	}
}

// delete removes the note with the given id, returning whether one was removed.
func (s *notificationStore) delete(id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.notes {
		if s.notes[i].ID == id {
			s.notes = append(s.notes[:i], s.notes[i+1:]...)
			s.persistLocked()
			return true
		}
	}
	return false
}

// clear removes all stored notes.
func (s *notificationStore) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notes = nil
	s.persistLocked()
}

// recent returns up to n notes, newest first.
func (s *notificationStore) recent(n int) []brNote {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n <= 0 || n > len(s.notes) {
		n = len(s.notes)
	}
	out := make([]brNote, 0, n)
	for i := len(s.notes) - 1; i >= len(s.notes)-n; i-- {
		out = append(out, s.notes[i])
	}
	return out
}
