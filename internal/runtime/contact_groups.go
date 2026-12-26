// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/decred/slog"
)

// archivedGroupID is the reserved builtin group; it is never stored in the
// groups list and cannot be renamed or deleted.
const archivedGroupID = "archived"

const defaultAutoArchiveDays = 30

type contactGroup struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// contactGroupAssignment places one contact (keyed by its zkidentity hex
// string, never by nick) into exactly one group. Pinned keeps an archived
// contact archived even when new messages arrive; Auto marks assignments
// made by the inactivity sweeper, which are the only ones auto-unarchived.
type contactGroupAssignment struct {
	Group  string    `json:"group"`
	Pinned bool      `json:"pinned,omitempty"`
	Auto   bool      `json:"auto,omitempty"`
	Since  time.Time `json:"since"`
}

type contactGroupsFile struct {
	AutoArchiveDays *int                              `json:"auto_archive_days,omitempty"`
	Groups          []contactGroup                    `json:"groups"`
	Contacts        map[string]contactGroupAssignment `json:"contacts"`
}

// contactGroupsStore persists the contact group layout to groups.json in the
// BR data dir, so it rides along in /backup tarballs and is per-wallet.
type contactGroupsStore struct {
	mu   sync.Mutex
	path string
	log  slog.Logger
	data contactGroupsFile
}

func newContactGroupsStore(dataDir string, log slog.Logger) *contactGroupsStore {
	s := &contactGroupsStore{
		path: filepath.Join(dataDir, "groups.json"),
		log:  log,
	}
	if data, err := os.ReadFile(s.path); err == nil {
		if err := json.Unmarshal(data, &s.data); err != nil {
			if log != nil {
				log.Warnf("Unable to parse groups.json (resetting to empty): %v", err)
			}
			backupCorruptFile(s.path, log)
			s.data = contactGroupsFile{}
		}
	} else if !errors.Is(err, os.ErrNotExist) && log != nil {
		log.Warnf("Unable to read groups.json: %v", err)
	}
	if s.data.Contacts == nil {
		s.data.Contacts = make(map[string]contactGroupAssignment)
	}
	return s
}

// persist writes the file atomically; callers hold s.mu.
func (s *contactGroupsStore) persist() error {
	data, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(s.path, data, 0o600)
}

func (s *contactGroupsStore) autoArchiveDays() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data.AutoArchiveDays == nil {
		return defaultAutoArchiveDays
	}
	return *s.data.AutoArchiveDays
}

func (s *contactGroupsStore) setAutoArchiveDays(n int) error {
	if n < 0 || n > 3650 {
		return errors.New("auto_archive_days out of range")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := s.data.AutoArchiveDays
	s.data.AutoArchiveDays = &n
	if err := s.persist(); err != nil {
		s.data.AutoArchiveDays = prev
		return err
	}
	return nil
}

// snapshot returns a copy of the stored state plus the effective threshold.
func (s *contactGroupsStore) snapshot() contactGroupsFile {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := contactGroupsFile{
		Groups:   append([]contactGroup(nil), s.data.Groups...),
		Contacts: make(map[string]contactGroupAssignment, len(s.data.Contacts)),
	}
	days := defaultAutoArchiveDays
	if s.data.AutoArchiveDays != nil {
		days = *s.data.AutoArchiveDays
	}
	out.AutoArchiveDays = &days
	for k, v := range s.data.Contacts {
		out.Contacts[k] = v
	}
	sort.Slice(out.Groups, func(i, j int) bool {
		return strings.ToLower(out.Groups[i].Name) < strings.ToLower(out.Groups[j].Name)
	})
	return out
}

func (s *contactGroupsStore) groupExists(id string) bool {
	for _, g := range s.data.Groups {
		if g.ID == id {
			return true
		}
	}
	return false
}

// assign moves a contact into a group ("" = back to the regular list,
// archivedGroupID allowed). Manual assignments always clear the Auto flag.
func (s *contactGroupsStore) assign(uidHex, group string, pinned bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, hadPrev := s.data.Contacts[uidHex]
	if group == "" {
		delete(s.data.Contacts, uidHex)
	} else {
		if group != archivedGroupID && !s.groupExists(group) {
			return errors.New("unknown group")
		}
		if group != archivedGroupID {
			pinned = false
		}
		s.data.Contacts[uidHex] = contactGroupAssignment{
			Group:  group,
			Pinned: pinned,
			Since:  time.Now(),
		}
	}
	if err := s.persist(); err != nil {
		if hadPrev {
			s.data.Contacts[uidHex] = prev
		} else {
			delete(s.data.Contacts, uidHex)
		}
		return err
	}
	return nil
}

func (s *contactGroupsStore) createGroup(name string) (contactGroup, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 64 {
		return contactGroup{}, errors.New("invalid group name")
	}
	if strings.EqualFold(name, "archived") {
		return contactGroup{}, errors.New("name is reserved")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.data.Groups {
		if strings.EqualFold(g.Name, name) {
			return contactGroup{}, errors.New("group name already exists")
		}
	}
	var id string
	for attempts := 0; attempts < 8; attempts++ {
		var rnd [4]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return contactGroup{}, err
		}
		candidate := "g-" + hex.EncodeToString(rnd[:])
		if !s.groupExists(candidate) {
			id = candidate
			break
		}
	}
	if id == "" {
		return contactGroup{}, errors.New("could not allocate unique group id")
	}
	g := contactGroup{ID: id, Name: name}
	s.data.Groups = append(s.data.Groups, g)
	if err := s.persist(); err != nil {
		s.data.Groups = s.data.Groups[:len(s.data.Groups)-1]
		return contactGroup{}, err
	}
	return g, nil
}

func (s *contactGroupsStore) renameGroup(id, name string) error {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 64 || strings.EqualFold(name, "archived") {
		return errors.New("invalid group name")
	}
	if id == archivedGroupID {
		return errors.New("the archived group cannot be renamed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.data.Groups {
		if g.ID != id && strings.EqualFold(g.Name, name) {
			return errors.New("group name already exists")
		}
	}
	for i := range s.data.Groups {
		if s.data.Groups[i].ID == id {
			prev := s.data.Groups[i].Name
			s.data.Groups[i].Name = name
			if err := s.persist(); err != nil {
				s.data.Groups[i].Name = prev
				return err
			}
			return nil
		}
	}
	return errors.New("unknown group")
}

// deleteGroup removes a group and returns its members to the regular list.
func (s *contactGroupsStore) deleteGroup(id string) error {
	if id == archivedGroupID {
		return errors.New("the archived group cannot be deleted")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := -1
	for i := range s.data.Groups {
		if s.data.Groups[i].ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		return errors.New("unknown group")
	}
	removedGroup := s.data.Groups[idx]
	s.data.Groups = append(s.data.Groups[:idx], s.data.Groups[idx+1:]...)
	var removedContacts map[string]contactGroupAssignment
	for uid, a := range s.data.Contacts {
		if a.Group == id {
			if removedContacts == nil {
				removedContacts = make(map[string]contactGroupAssignment)
			}
			removedContacts[uid] = a
			delete(s.data.Contacts, uid)
		}
	}
	if err := s.persist(); err != nil {
		s.data.Groups = append(s.data.Groups, contactGroup{})
		copy(s.data.Groups[idx+1:], s.data.Groups[idx:])
		s.data.Groups[idx] = removedGroup
		for uid, a := range removedContacts {
			s.data.Contacts[uid] = a
		}
		return err
	}
	return nil
}

// maybeAutoUnarchive returns the contact to the regular list when it was
// auto-archived and not pinned. Returns true when an unarchive persisted.
func (s *contactGroupsStore) maybeAutoUnarchive(uidHex string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.data.Contacts[uidHex]
	if !ok || a.Group != archivedGroupID || !a.Auto || a.Pinned {
		return false
	}
	delete(s.data.Contacts, uidHex)
	if err := s.persist(); err != nil {
		s.data.Contacts[uidHex] = a
		if s.log != nil {
			s.log.Warnf("Persist contact groups on auto-unarchive: %v", err)
		}
		return false
	}
	return true
}

// autoArchiveBatch marks qualifying contacts as auto-archived (only when they
// have no assignment yet, so manual choices are never overridden), drops
// assignments for contacts no longer in valid, and writes groups.json at most
// once. Returns the UIDs newly archived when persistence succeeds.
func (s *contactGroupsStore) autoArchiveBatch(staleUIDs []string, valid map[string]bool) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var archived []string
	for _, uid := range staleUIDs {
		if _, ok := s.data.Contacts[uid]; ok {
			continue
		}
		s.data.Contacts[uid] = contactGroupAssignment{
			Group: archivedGroupID,
			Auto:  true,
			Since: now,
		}
		archived = append(archived, uid)
	}
	var pruned map[string]contactGroupAssignment
	for uid, a := range s.data.Contacts {
		if !valid[uid] {
			if pruned == nil {
				pruned = make(map[string]contactGroupAssignment)
			}
			pruned[uid] = a
			delete(s.data.Contacts, uid)
		}
	}
	if len(archived) == 0 && len(pruned) == 0 {
		return nil
	}
	if err := s.persist(); err != nil {
		for _, uid := range archived {
			delete(s.data.Contacts, uid)
		}
		for uid, a := range pruned {
			s.data.Contacts[uid] = a
		}
		if s.log != nil {
			s.log.Warnf("Persist contact groups on sweep: %v", err)
		}
		return nil
	}
	return archived
}
