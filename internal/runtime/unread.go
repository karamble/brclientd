// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/companyzero/bisonrelay/client"
	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"
	"github.com/karamble/brmcp"

	"github.com/karamble/brclientd/internal/msig"
)

// Unread counts follow bruig: the client db keeps, per contact and per group,
// the time of the last message read (LastReadMsgTime), and a chat's unread
// messages are the logged ones a peer wrote after it.
//
// Routes (registered from status_server.go Run()):
//   GET  /unread            counts for every contact and group, non-zero only
//   GET  /unread?uid=<hex>  one contact
//   GET  /unread?gcid=<hex> one group
//   POST /unread/mark-read  {uid} or {gcid}

// unreadSeededFile records that the last-read marks present on the first
// start of a brclientd keeping unread counts were seeded.
const unreadSeededFile = "unread-seeded"

// unreadCandidate reports whether a logged entry is a message a peer wrote,
// as opposed to our own line or a daemon line.
func unreadCandidate(e clientdb.PMLogEntry, myNick string) bool {
	return !e.Internal && e.From != myNick
}

// countUnread counts the peer messages logged after since.
func countUnread(entries []clientdb.PMLogEntry, since time.Time, myNick string) int {
	n := 0
	for _, e := range entries {
		if unreadCandidate(e, myNick) && e.Timestamp > since.Unix() {
			n++
		}
	}
	return n
}

// newestUnread returns the time of the newest peer message, false when there
// is none. Our own lines carry the local clock and never set the mark, so a
// clock running ahead cannot hide a reply.
func newestUnread(entries []clientdb.PMLogEntry, myNick string) (time.Time, bool) {
	var newest int64
	found := false
	for _, e := range entries {
		if unreadCandidate(e, myNick) && (!found || e.Timestamp > newest) {
			newest, found = e.Timestamp, true
		}
	}
	if !found {
		return time.Time{}, false
	}
	return time.Unix(newest, 0), true
}

// seedMark returns the mark to seed for a chat: its newest peer message, and
// only while the chat has never been marked.
func seedMark(mark time.Time, entries []clientdb.PMLogEntry, myNick string) (time.Time, bool) {
	if !mark.IsZero() {
		return time.Time{}, false
	}
	return newestUnread(entries, myNick)
}

// visiblePMEntries drops the PM log entries the chat never shows. MCP
// envelope frames are agent protocol traffic and shared-wallet frames are
// replayed via /msig/history, so both are hidden unconditionally; FilterPM
// gets the conversation uid, so uid-scoped rules work.
func visiblePMEntries(c *client.Client, uid zkidentity.ShortID, entries []clientdb.PMLogEntry) []clientdb.PMLogEntry {
	filtered := entries[:0]
	for _, e := range entries {
		if brmcp.IsEnvelope(e.Message) || msig.IsEnvelope(e.Message) {
			continue
		}
		if c != nil {
			if ok, _ := c.FilterPM(uid, e.Message); ok {
				continue
			}
		}
		filtered = append(filtered, e)
	}
	return filtered
}

// visibleGCEntries drops the GC log entries a content filter hides. The BR
// library filters GC messages only on the live receive path, so messages
// stored before a rule was added remain in the log. PMLogEntry carries no
// sender uid, so the zero uid is used: global and gc-scoped rules still match
// on content, uid-scoped rules are skipped.
func visibleGCEntries(c *client.Client, gcid zkidentity.ShortID, entries []clientdb.PMLogEntry) []clientdb.PMLogEntry {
	var zeroUID clientintf.UserID
	filtered := entries[:0]
	for _, e := range entries {
		if ok, _ := c.FilterGCM(zeroUID, gcid, e.Message); ok {
			continue
		}
		filtered = append(filtered, e)
	}
	return filtered
}

// readVisiblePM reads a contact's whole PM log as the chat shows it. A contact
// whose addressbook identity file is missing has no readable log and reads as
// empty, as in /history/pm.
func readVisiblePM(ctx context.Context, db *clientdb.DB, c *client.Client, uid zkidentity.ShortID) ([]clientdb.PMLogEntry, error) {
	var entries []clientdb.PMLogEntry
	err := db.View(ctx, func(tx clientdb.ReadTx) error {
		var err error
		entries, err = db.ReadLogPM(tx, uid, math.MaxInt32, 0)
		return err
	})
	if errors.Is(err, clientdb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return visiblePMEntries(c, uid, entries), nil
}

// readVisibleGC reads a group's whole log as the chat shows it. The log is
// keyed by GroupChat.Name(), the local alias when set.
func readVisibleGC(ctx context.Context, db *clientdb.DB, c *client.Client, gc clientdb.GroupChat) ([]clientdb.PMLogEntry, error) {
	gcid := gc.Metadata.ID
	var entries []clientdb.PMLogEntry
	err := db.View(ctx, func(tx clientdb.ReadTx) error {
		var err error
		entries, err = db.ReadLogGCMsg(tx, gc.Name(), gcid, math.MaxInt32, 0)
		return err
	})
	if err != nil {
		return nil, err
	}
	return visibleGCEntries(c, gcid, entries), nil
}

// chatRef names one conversation: a contact, or a group when isGC.
type chatRef struct {
	id   zkidentity.ShortID
	isGC bool
}

// parseChatRef reads exactly one of uid or gcid.
func parseChatRef(uidHex, gcidHex string) (chatRef, error) {
	if (uidHex == "") == (gcidHex == "") {
		return chatRef{}, errors.New("give exactly one of uid or gcid")
	}
	ref := chatRef{isGC: gcidHex != ""}
	hex, field := uidHex, "uid"
	if ref.isGC {
		hex, field = gcidHex, "gcid"
	}
	if err := ref.id.FromString(hex); err != nil {
		return chatRef{}, errors.New("invalid " + field + ": " + err.Error())
	}
	return ref, nil
}

// chatState reads one conversation's last-read mark and visible log.
func (s *StatusServer) chatState(ctx context.Context, c *client.Client, ref chatRef) (time.Time, []clientdb.PMLogEntry, error) {
	if ref.isGC {
		gc, err := c.GetGCDB(ref.id)
		if err != nil {
			return time.Time{}, nil, err
		}
		entries, err := readVisibleGC(ctx, s.DB, c, gc)
		return gc.LastReadMsgTime, entries, err
	}
	ab, err := c.AddressBookEntry(ref.id)
	if err != nil {
		return time.Time{}, nil, err
	}
	entries, err := readVisiblePM(ctx, s.DB, c, ref.id)
	return ab.LastReadMsgTime, entries, err
}

// unreadClient checks the method and that the client and its db are up.
func (s *StatusServer) unreadClient(w http.ResponseWriter, r *http.Request, method string) *client.Client {
	if r.Method != method {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return nil
	}
	c := s.currentClient()
	if c == nil || s.DB == nil {
		http.Error(w, "BR client not yet running", http.StatusServiceUnavailable)
		return nil
	}
	return c
}

func (s *StatusServer) handleUnread(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	uidHex, gcidHex := q.Get("uid"), q.Get("gcid")
	var ref chatRef
	one := uidHex != "" || gcidHex != ""
	if one {
		var err error
		if ref, err = parseChatRef(uidHex, gcidHex); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	c := s.unreadClient(w, r, http.MethodGet)
	if c == nil {
		return
	}
	out := struct {
		PM map[string]int `json:"pm"`
		GC map[string]int `json:"gc"`
	}{PM: map[string]int{}, GC: map[string]int{}}
	add := func(ref chatRef, n int) {
		if n == 0 {
			return
		}
		if ref.isGC {
			out.GC[ref.id.String()] = n
		} else {
			out.PM[ref.id.String()] = n
		}
	}
	myNick := c.LocalNick()

	if one {
		mark, entries, err := s.chatState(r.Context(), c, ref)
		if err != nil {
			http.Error(w, "read chat: "+err.Error(), http.StatusNotFound)
			return
		}
		add(ref, countUnread(entries, mark, myNick))
	} else {
		// A chat whose log cannot be read is left out rather than failing
		// every other count.
		for _, e := range c.AddressBook() {
			if e.ID == nil {
				continue
			}
			uid := e.ID.Identity
			entries, err := readVisiblePM(r.Context(), s.DB, c, uid)
			if err != nil {
				s.Log.Warnf("unread: read pm log of %s: %v", uid, err)
				continue
			}
			add(chatRef{id: uid}, countUnread(entries, e.LastReadMsgTime, myNick))
		}
		gcs, err := c.ListGCs()
		if err != nil {
			http.Error(w, "list gcs: "+err.Error(), http.StatusInternalServerError)
			return
		}
		for _, gc := range gcs {
			entries, err := readVisibleGC(r.Context(), s.DB, c, gc)
			if err != nil {
				s.Log.Warnf("unread: read gc log of %s: %v", gc.Metadata.ID, err)
				continue
			}
			add(chatRef{id: gc.Metadata.ID, isGC: true}, countUnread(entries, gc.LastReadMsgTime, myNick))
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// handleMarkRead moves a chat's last-read mark to its newest peer message and
// tells every listener, so all open views clear it.
func (s *StatusServer) handleMarkRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		UID  string `json:"uid"`
		GCID string `json:"gcid"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "decode body: "+err.Error(), http.StatusBadRequest)
		return
	}
	ref, err := parseChatRef(req.UID, req.GCID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c := s.unreadClient(w, r, http.MethodPost)
	if c == nil {
		return
	}
	mark, entries, err := s.chatState(r.Context(), c, ref)
	if err != nil {
		http.Error(w, "read chat: "+err.Error(), http.StatusNotFound)
		return
	}
	if newest, ok := newestUnread(entries, c.LocalNick()); ok && newest.After(mark) {
		if err := c.UpdateLastMsgReadTime(ref.id, newest, ref.isGC); err != nil {
			http.Error(w, "mark read: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if s.Notifs != nil {
		key := "uid"
		if ref.isGC {
			key = "gcid"
		}
		s.Notifs.Publish(NotifEvent{
			Type:    "chat-read",
			Payload: map[string]any{key: ref.id.String()},
		})
	}
	w.WriteHeader(http.StatusNoContent)
}

// seedLastRead runs once per identity. A chat never marked read has a zero
// last-read time, which would count its whole history as unread, so, as bruig
// does on its upgrade, each zero mark is set to the chat's newest peer
// message. After the seed a zero mark means never read, so a new contact's
// first messages count. Failures are logged and never stop the daemon.
func seedLastRead(ctx context.Context, c *client.Client, db *clientdb.DB, dataDir string, log slog.Logger) error {
	marker := filepath.Join(dataDir, unreadSeededFile)
	if _, err := os.Stat(marker); err == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return nil
	case <-c.AddressBookLoaded():
	}
	myNick := c.LocalNick()
	seeded := 0
	seed := func(ref chatRef, mark time.Time, entries []clientdb.PMLogEntry) {
		newest, ok := seedMark(mark, entries, myNick)
		if !ok {
			return
		}
		if err := c.UpdateLastMsgReadTime(ref.id, newest, ref.isGC); err != nil {
			log.Warnf("Unable to seed the last-read time of %s: %v", ref.id, err)
			return
		}
		seeded++
	}
	for _, e := range c.AddressBook() {
		if e.ID == nil || !e.LastReadMsgTime.IsZero() {
			continue
		}
		entries, err := readVisiblePM(ctx, db, c, e.ID.Identity)
		if err != nil {
			log.Warnf("Unable to read the pm log of %s: %v", e.ID.Identity, err)
			continue
		}
		seed(chatRef{id: e.ID.Identity}, e.LastReadMsgTime, entries)
	}
	gcs, err := c.ListGCs()
	if err != nil {
		log.Warnf("Unable to list groups to seed their last-read times: %v", err)
	}
	for _, gc := range gcs {
		if !gc.LastReadMsgTime.IsZero() {
			continue
		}
		entries, err := readVisibleGC(ctx, db, c, gc)
		if err != nil {
			log.Warnf("Unable to read the gc log of %s: %v", gc.Metadata.ID, err)
			continue
		}
		seed(chatRef{id: gc.Metadata.ID, isGC: true}, gc.LastReadMsgTime, entries)
	}
	if ctx.Err() != nil {
		return nil
	}
	stamp := []byte(time.Now().UTC().Format(time.RFC3339) + "\n")
	if err := os.WriteFile(marker, stamp, 0o600); err != nil {
		log.Warnf("Unable to record the last-read seed, it runs again next start: %v", err)
	}
	log.Infof("Seeded the last-read time of %d chats", seeded)
	return nil
}
