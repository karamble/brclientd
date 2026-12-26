// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/fnv"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/companyzero/bisonrelay/client"
	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/client/clientintf"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"
	"github.com/karamble/brmcp"

	"github.com/karamble/brclientd/internal/msig"
)

type msgLogStat struct {
	name      string
	size      int64
	modNano   int64
	ambiguous bool
}

type unreadCacheEntry struct {
	logName      string
	logSize      int64
	logModNano   int64
	lastReadUnix int64
	myNick       string
	filterHash   uint64
	count        int
}

const maxUnreadCacheEntries = 4096

// indexMsgLogs scans msgsRoot once and maps each 64-hex UID or GCID to its
// log file's metadata. When multiple historical log files exist for the same
// ID (e.g. across a nick/GC rename), the entry is marked ambiguous so callers
// fall back to ReadLogPM/ReadLogGCMsg without caching.
func indexMsgLogs(msgsRoot string) (pmLogs, gcLogs map[string]msgLogStat, ok bool) {
	if msgsRoot == "" {
		return nil, nil, false
	}
	entries, err := os.ReadDir(msgsRoot)
	if err != nil {
		return nil, nil, false
	}
	pmLogs = make(map[string]msgLogStat, len(entries))
	gcLogs = make(map[string]msgLogStat)
	record := func(m map[string]msgLogStat, id string, st msgLogStat) {
		if prev, exists := m[id]; exists {
			prev.ambiguous = true
			m[id] = prev
			return
		}
		m[id] = st
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		base := strings.TrimSuffix(name, ".log")
		dot := strings.LastIndexByte(base, '.')
		if dot < 0 {
			continue
		}
		idHex := base[dot+1:]
		if len(idHex) != 64 {
			continue
		}
		var id zkidentity.ShortID
		if err := id.FromString(idHex); err != nil {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		st := msgLogStat{
			name:    name,
			size:    info.Size(),
			modNano: info.ModTime().UnixNano(),
		}
		normID := id.String()
		// A PM contact whose nick starts with "groupchat." produces a
		// "groupchat.<rest>.<uid>.log" filename indistinguishable from a GC
		// log by prefix alone, so index groupchat.* files in both maps;
		// callers look up address-book UIDs in pmLogs and GC IDs in gcLogs.
		record(pmLogs, normID, st)
		if strings.HasPrefix(name, "groupchat.") {
			record(gcLogs, normID, st)
		}
	}
	return pmLogs, gcLogs, true
}

// contentFilterFingerprint hashes the client's in-memory content filters so
// any filter addition, edit, or removal invalidates cached unread counts.
func contentFilterFingerprint(c *client.Client) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	for _, cf := range c.ListContentFilters() {
		binary.LittleEndian.PutUint64(buf[:], cf.ID)
		_, _ = h.Write(buf[:])
		if cf.UID != nil {
			_, _ = h.Write(cf.UID[:])
		}
		_, _ = h.Write([]byte{0})
		if cf.GC != nil {
			_, _ = h.Write(cf.GC[:])
		}
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(cf.Regexp))
		flags := byte(0)
		if cf.SkipPMs {
			flags |= 1
		}
		if cf.SkipGCMs {
			flags |= 2
		}
		_, _ = h.Write([]byte{flags, 0xff})
	}
	return h.Sum64()
}

func (s *StatusServer) lookupUnreadCache(ref chatRef, st msgLogStat, lastReadUnix int64, myNick string, filterHash uint64) (int, bool) {
	s.unreadCacheMu.Lock()
	defer s.unreadCacheMu.Unlock()
	if s.unreadCache == nil {
		return 0, false
	}
	e, ok := s.unreadCache[ref]
	if !ok {
		return 0, false
	}
	if e.logName == st.name && e.logSize == st.size && e.logModNano == st.modNano &&
		e.lastReadUnix == lastReadUnix && e.myNick == myNick && e.filterHash == filterHash {
		return e.count, true
	}
	return 0, false
}

func (s *StatusServer) storeUnreadCache(ref chatRef, st msgLogStat, lastReadUnix int64, myNick string, filterHash uint64, count int) {
	s.unreadCacheMu.Lock()
	defer s.unreadCacheMu.Unlock()
	if s.unreadCache == nil {
		s.unreadCache = make(map[chatRef]unreadCacheEntry)
	} else if _, exists := s.unreadCache[ref]; !exists && len(s.unreadCache) >= maxUnreadCacheEntries {
		for k := range s.unreadCache {
			delete(s.unreadCache, k)
			break
		}
	}
	s.unreadCache[ref] = unreadCacheEntry{
		logName:      st.name,
		logSize:      st.size,
		logModNano:   st.modNano,
		lastReadUnix: lastReadUnix,
		myNick:       myNick,
		filterHash:   filterHash,
		count:        count,
	}
}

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

// countUnreadFiltered counts peer messages logged after since that satisfy
// visible, evaluating visible only after cheap nick/internal/timestamp checks
// pass so already-read history does not incur envelope or regexp filter costs.
func countUnreadFiltered(entries []clientdb.PMLogEntry, since time.Time, myNick string, visible func(string) bool) int {
	n := 0
	sinceUnix := since.Unix()
	for _, e := range entries {
		if unreadCandidate(e, myNick) && e.Timestamp > sinceUnix && visible(e.Message) {
			n++
		}
	}
	return n
}

// newestUnreadFiltered returns the newest visible peer message timestamp
// (strictly greater than floorUnix when hasFloor is true), scanning backward
// so older already-read entries skip envelope and regexp filter checks.
func newestUnreadFiltered(entries []clientdb.PMLogEntry, myNick string, floorUnix int64, hasFloor bool, visible func(string) bool) (time.Time, bool) {
	var newest int64
	found := false
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		if !unreadCandidate(e, myNick) {
			continue
		}
		if hasFloor && e.Timestamp <= floorUnix {
			continue
		}
		if found && e.Timestamp <= newest {
			continue
		}
		if visible(e.Message) {
			newest, found = e.Timestamp, true
		}
	}
	if !found {
		return time.Time{}, false
	}
	return time.Unix(newest, 0), true
}

func isVisiblePM(c *client.Client, uid zkidentity.ShortID, msg string) bool {
	if brmcp.IsEnvelope(msg) || msig.IsEnvelope(msg) {
		return false
	}
	if c != nil {
		if ok, _ := c.FilterPM(uid, msg); ok {
			return false
		}
	}
	return true
}

// visiblePMEntries drops the PM log entries the chat never shows. MCP
// envelope frames are agent protocol traffic and shared-wallet frames are
// replayed via /msig/history, so both are hidden unconditionally; FilterPM
// gets the conversation uid, so uid-scoped rules work.
func visiblePMEntries(c *client.Client, uid zkidentity.ShortID, entries []clientdb.PMLogEntry) []clientdb.PMLogEntry {
	filtered := entries[:0]
	for _, e := range entries {
		if !isVisiblePM(c, uid, e.Message) {
			continue
		}
		filtered = append(filtered, e)
	}
	return filtered
}

func isVisibleGC(c *client.Client, gcid zkidentity.ShortID, msg string) bool {
	if c == nil {
		return true
	}
	var zeroUID clientintf.UserID
	ok, _ := c.FilterGCM(zeroUID, gcid, msg)
	return !ok
}

// visibleGCEntries drops the GC log entries a content filter hides. The BR
// library filters GC messages only on the live receive path, so messages
// stored before a rule was added remain in the log. PMLogEntry carries no
// sender uid, so the zero uid is used: global and gc-scoped rules still match
// on content, uid-scoped rules are skipped.
func visibleGCEntries(c *client.Client, gcid zkidentity.ShortID, entries []clientdb.PMLogEntry) []clientdb.PMLogEntry {
	filtered := entries[:0]
	for _, e := range entries {
		if !isVisibleGC(c, gcid, e.Message) {
			continue
		}
		filtered = append(filtered, e)
	}
	return filtered
}

func readRawPM(ctx context.Context, db *clientdb.DB, uid zkidentity.ShortID) ([]clientdb.PMLogEntry, error) {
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
	return entries, nil
}

func readRawGC(ctx context.Context, db *clientdb.DB, gc clientdb.GroupChat) ([]clientdb.PMLogEntry, error) {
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
	return entries, nil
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
		var (
			mark time.Time
			gc   clientdb.GroupChat
			err  error
		)
		if ref.isGC {
			gc, err = c.GetGCDB(ref.id)
			if err == nil {
				mark = gc.LastReadMsgTime
			}
		} else {
			var ab *clientdb.AddressBookEntry
			ab, err = c.AddressBookEntry(ref.id)
			if err == nil {
				mark = ab.LastReadMsgTime
			}
		}
		if err != nil {
			http.Error(w, "read chat: "+err.Error(), http.StatusNotFound)
			return
		}
		pmLogs, gcLogs, haveIndex := indexMsgLogs(s.MsgsRoot)
		var (
			st         msgLogStat
			filterHash uint64
			canCache   bool
		)
		if haveIndex {
			filterHash = contentFilterFingerprint(c)
			logs := pmLogs
			if ref.isGC {
				logs = gcLogs
			}
			var exists bool
			st, exists = logs[ref.id.String()]
			if !exists {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(out)
				return
			}
			if !st.ambiguous {
				canCache = true
				if n, hit := s.lookupUnreadCache(ref, st, mark.Unix(), myNick, filterHash); hit {
					add(ref, n)
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(out)
					return
				}
			}
		}
		var (
			entries []clientdb.PMLogEntry
			n       int
		)
		if ref.isGC {
			entries, err = readRawGC(r.Context(), s.DB, gc)
			if err == nil {
				n = countUnreadFiltered(entries, mark, myNick, func(msg string) bool {
					return isVisibleGC(c, ref.id, msg)
				})
			}
		} else {
			entries, err = readRawPM(r.Context(), s.DB, ref.id)
			if err == nil {
				n = countUnreadFiltered(entries, mark, myNick, func(msg string) bool {
					return isVisiblePM(c, ref.id, msg)
				})
			}
		}
		if err != nil {
			http.Error(w, "read chat: "+err.Error(), http.StatusNotFound)
			return
		}
		if canCache {
			s.storeUnreadCache(ref, st, mark.Unix(), myNick, filterHash, n)
		}
		add(ref, n)
	} else {
		pmLogs, gcLogs, haveIndex := indexMsgLogs(s.MsgsRoot)
		var filterHash uint64
		if haveIndex {
			filterHash = contentFilterFingerprint(c)
		}
		// A chat whose log cannot be read is left out rather than failing
		// every other count.
		for _, e := range c.AddressBook() {
			if e == nil || e.ID == nil {
				continue
			}
			uid := e.ID.Identity
			ref := chatRef{id: uid}
			var st msgLogStat
			canCache := false
			if haveIndex {
				var exists bool
				st, exists = pmLogs[uid.String()]
				if !exists {
					continue
				}
				if !st.ambiguous {
					canCache = true
					if n, hit := s.lookupUnreadCache(ref, st, e.LastReadMsgTime.Unix(), myNick, filterHash); hit {
						add(ref, n)
						continue
					}
				}
			}
			entries, err := readRawPM(r.Context(), s.DB, uid)
			if err != nil {
				s.Log.Warnf("unread: read pm log of %s: %v", uid, err)
				continue
			}
			n := countUnreadFiltered(entries, e.LastReadMsgTime, myNick, func(msg string) bool {
				return isVisiblePM(c, uid, msg)
			})
			if canCache {
				s.storeUnreadCache(ref, st, e.LastReadMsgTime.Unix(), myNick, filterHash, n)
			}
			add(ref, n)
		}
		gcs, err := c.ListGCs()
		if err != nil {
			http.Error(w, "list gcs: "+err.Error(), http.StatusInternalServerError)
			return
		}
		for _, gc := range gcs {
			ref := chatRef{id: gc.Metadata.ID, isGC: true}
			var st msgLogStat
			canCache := false
			if haveIndex {
				var exists bool
				st, exists = gcLogs[gc.Metadata.ID.String()]
				if !exists {
					continue
				}
				if !st.ambiguous {
					canCache = true
					if n, hit := s.lookupUnreadCache(ref, st, gc.LastReadMsgTime.Unix(), myNick, filterHash); hit {
						add(ref, n)
						continue
					}
				}
			}
			entries, err := readRawGC(r.Context(), s.DB, gc)
			if err != nil {
				s.Log.Warnf("unread: read gc log of %s: %v", gc.Metadata.ID, err)
				continue
			}
			n := countUnreadFiltered(entries, gc.LastReadMsgTime, myNick, func(msg string) bool {
				return isVisibleGC(c, gc.Metadata.ID, msg)
			})
			if canCache {
				s.storeUnreadCache(ref, st, gc.LastReadMsgTime.Unix(), myNick, filterHash, n)
			}
			add(ref, n)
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
	if err := decodeJSON(w, r, maxControlJSONBytes, &req); err != nil {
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
	var (
		mark    time.Time
		entries []clientdb.PMLogEntry
		visible func(string) bool
	)
	if ref.isGC {
		gc, gerr := c.GetGCDB(ref.id)
		if gerr != nil {
			http.Error(w, "read chat: "+gerr.Error(), http.StatusNotFound)
			return
		}
		mark = gc.LastReadMsgTime
		entries, err = readRawGC(r.Context(), s.DB, gc)
		visible = func(msg string) bool { return isVisibleGC(c, ref.id, msg) }
	} else {
		ab, aerr := c.AddressBookEntry(ref.id)
		if aerr != nil {
			http.Error(w, "read chat: "+aerr.Error(), http.StatusNotFound)
			return
		}
		mark = ab.LastReadMsgTime
		entries, err = readRawPM(r.Context(), s.DB, ref.id)
		visible = func(msg string) bool { return isVisiblePM(c, ref.id, msg) }
	}
	if err != nil {
		http.Error(w, "read chat: "+err.Error(), http.StatusNotFound)
		return
	}
	if newest, ok := newestUnreadFiltered(entries, c.LocalNick(), mark.Unix(), !mark.IsZero(), visible); ok && newest.After(mark) {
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
	seed := func(ref chatRef, mark time.Time, entries []clientdb.PMLogEntry, visible func(string) bool) {
		if !mark.IsZero() {
			return
		}
		newest, ok := newestUnreadFiltered(entries, myNick, 0, false, visible)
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
		uid := e.ID.Identity
		entries, err := readRawPM(ctx, db, uid)
		if err != nil {
			log.Warnf("Unable to read the pm log of %s: %v", uid, err)
			continue
		}
		seed(chatRef{id: uid}, e.LastReadMsgTime, entries, func(msg string) bool {
			return isVisiblePM(c, uid, msg)
		})
	}
	gcs, err := c.ListGCs()
	if err != nil {
		log.Warnf("Unable to list groups to seed their last-read times: %v", err)
	}
	for _, gc := range gcs {
		if !gc.LastReadMsgTime.IsZero() {
			continue
		}
		gcid := gc.Metadata.ID
		entries, err := readRawGC(ctx, db, gc)
		if err != nil {
			log.Warnf("Unable to read the gc log of %s: %v", gcid, err)
			continue
		}
		seed(chatRef{id: gcid, isGC: true}, gc.LastReadMsgTime, entries, func(msg string) bool {
			return isVisibleGC(c, gcid, msg)
		})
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
