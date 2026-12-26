// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"
	"github.com/karamble/brmcp/wire"

	"github.com/karamble/brclientd/internal/msig"
)

const unreadTestNick = "me"

func peerLine(msg string, ts time.Time) clientdb.PMLogEntry {
	return clientdb.PMLogEntry{From: "bob", Message: msg, Timestamp: ts.Unix()}
}

func allowAllMessages(string) bool { return true }

func TestCountUnreadCountsPeerMessagesAfterTheMark(t *testing.T) {
	now := time.Now()
	mark := now.Add(-time.Hour)
	entries := []clientdb.PMLogEntry{
		peerLine("before the mark", now.Add(-2*time.Hour)),
		peerLine("at the mark", mark),
		{From: unreadTestNick, Message: "my reply", Timestamp: now.Add(-30 * time.Minute).Unix()},
		{From: "bob", Message: "Completed KX", Timestamp: now.Add(-20 * time.Minute).Unix(), Internal: true},
		peerLine("new one", now.Add(-10*time.Minute)),
		peerLine("new two", now),
	}
	if got := countUnreadFiltered(entries, mark, unreadTestNick, allowAllMessages); got != 2 {
		t.Errorf("after the mark: %d unread, want 2", got)
	}
	// A chat never marked read counts every peer message.
	if got := countUnreadFiltered(entries, time.Time{}, unreadTestNick, allowAllMessages); got != 4 {
		t.Errorf("never read: %d unread, want 4", got)
	}
}

func TestNewestUnreadSkipsOwnAndDaemonLines(t *testing.T) {
	now := time.Now()
	peer := now.Add(-time.Hour)
	entries := []clientdb.PMLogEntry{
		peerLine("older", now.Add(-2*time.Hour)),
		peerLine("newest from the peer", peer),
		// Our own line, stamped by a local clock running ahead.
		{From: unreadTestNick, Message: "my reply", Timestamp: now.Add(time.Hour).Unix()},
		{From: "bob", Message: "Completed KX", Timestamp: now.Unix(), Internal: true},
	}
	got, ok := newestUnreadFiltered(entries, unreadTestNick, 0, false, allowAllMessages)
	if !ok || got.Unix() != peer.Unix() {
		t.Fatalf("newest = %v (%v), want the peer message at %v", got, ok, peer)
	}
	if n := countUnreadFiltered(entries, got, unreadTestNick, allowAllMessages); n != 0 {
		t.Errorf("%d unread after marking at the newest, want 0", n)
	}
	if _, ok := newestUnreadFiltered(entries[2:], unreadTestNick, 0, false, allowAllMessages); ok {
		t.Error("own and daemon lines alone gave a mark, want none")
	}
}

func TestNewestUnreadFilteredRespectsFloorAndEmptyEntries(t *testing.T) {
	now := time.Now()
	earlier := now.Add(-time.Hour)
	entries := []clientdb.PMLogEntry{peerLine("hi", earlier), peerLine("there", now)}
	if got, ok := newestUnreadFiltered(entries, unreadTestNick, 0, false, allowAllMessages); !ok || got.Unix() != now.Unix() {
		t.Errorf("unfloored: newest %v (%v), want %v", got, ok, now)
	}
	if got, ok := newestUnreadFiltered(entries, unreadTestNick, earlier.Unix(), true, allowAllMessages); !ok || got.Unix() != now.Unix() {
		t.Errorf("floored at earlier: newest %v (%v), want %v", got, ok, now)
	}
	if _, ok := newestUnreadFiltered(entries, unreadTestNick, now.Unix(), true, allowAllMessages); ok {
		t.Error("floored at newest: returned a mark, want none")
	}
	if _, ok := newestUnreadFiltered(nil, unreadTestNick, 0, false, allowAllMessages); ok {
		t.Error("an empty chat returned a mark, want none")
	}
}

// Agent and shared-wallet frames stay in the log but are never shown, so they
// must never count as unread either.
func TestVisiblePMEntriesHidesProtocolFrames(t *testing.T) {
	now := time.Now()
	frames, err := wire.Encode(wire.NewID(), []byte(`{"jsonrpc":"2.0"}`), time.Time{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	entries := []clientdb.PMLogEntry{
		peerLine(frames[0], now),
		peerLine(msig.SampleEnvelope, now),
		peerLine("hello", now),
	}
	if n := countUnreadFiltered(entries, time.Time{}, unreadTestNick, func(msg string) bool {
		return isVisiblePM(nil, zkidentity.ShortID{}, msg)
	}); n != 1 {
		t.Errorf("%d unread, want 1", n)
	}
	visible := visiblePMEntries(nil, zkidentity.ShortID{}, entries)
	if len(visible) != 1 || visible[0].Message != "hello" {
		t.Fatalf("visible = %+v, want only the chat line", visible)
	}
}

func TestParseChatRef(t *testing.T) {
	var id zkidentity.ShortID
	id[0], id[31] = 0x0a, 0xb0
	hex := id.String()
	if ref, err := parseChatRef(hex, ""); err != nil || ref.isGC || ref.id != id {
		t.Errorf("uid: %+v %v", ref, err)
	}
	if ref, err := parseChatRef("", hex); err != nil || !ref.isGC || ref.id != id {
		t.Errorf("gcid: %+v %v", ref, err)
	}
	for name, ids := range map[string][2]string{
		"both":    {hex, hex},
		"neither": {"", ""},
		"bad uid": {"zz", ""},
		"bad gc":  {"", hex[:62]},
	} {
		if ref, err := parseChatRef(ids[0], ids[1]); err == nil {
			t.Errorf("%s: got %+v, want an error", name, ref)
		}
	}
}

func TestUnreadRoutesRejectBadRequests(t *testing.T) {
	var id zkidentity.ShortID
	id[0] = 0x01
	hex := id.String()
	s := &StatusServer{}
	for _, tc := range []struct {
		name, method, target, body string
		handler                    http.HandlerFunc
	}{
		{"unread with both ids", http.MethodGet, "/unread?uid=" + hex + "&gcid=" + hex, "", s.handleUnread},
		{"unread with a bad uid", http.MethodGet, "/unread?uid=zz", "", s.handleUnread},
		{"mark-read with neither id", http.MethodPost, "/unread/mark-read", "{}", s.handleMarkRead},
		{"mark-read with both ids", http.MethodPost, "/unread/mark-read", `{"uid":"` + hex + `","gcid":"` + hex + `"}`, s.handleMarkRead},
		{"mark-read with a bad gcid", http.MethodPost, "/unread/mark-read", `{"gcid":"zz"}`, s.handleMarkRead},
		{"mark-read with a broken body", http.MethodPost, "/unread/mark-read", "{", s.handleMarkRead},
	} {
		rec := httptest.NewRecorder()
		tc.handler(rec, httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", tc.name, rec.Code)
		}
	}
	// A valid request before the client runs is unavailable, not bad.
	rec := httptest.NewRecorder()
	s.handleUnread(rec, httptest.NewRequest(http.MethodGet, "/unread", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("no client: status %d, want 503", rec.Code)
	}
}

// A restart finds the marker and returns before it needs the client.
func TestSeedLastReadRunsOncePerIdentity(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, unreadSeededFile), []byte("x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := seedLastRead(context.Background(), nil, nil, dir, slog.Disabled); err != nil {
		t.Fatalf("seedLastRead: %v", err)
	}
}

func TestCountAndNewestUnreadFilteredSkipAlreadyReadEntries(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	entries := make([]clientdb.PMLogEntry, 0, 1005)
	for i := 0; i < 1000; i++ {
		entries = append(entries, peerLine("old-msg", base.Add(time.Duration(i)*time.Second)))
	}
	mark := base.Add(999 * time.Second)
	entries = append(entries,
		clientdb.PMLogEntry{From: unreadTestNick, Message: "my-msg", Timestamp: base.Add(1001 * time.Second).Unix()},
		clientdb.PMLogEntry{From: "bob", Message: "internal", Timestamp: base.Add(1002 * time.Second).Unix(), Internal: true},
		peerLine("blocked-spam", base.Add(1003*time.Second)),
		peerLine("visible-1", base.Add(1004*time.Second)),
		peerLine("visible-2", base.Add(1005*time.Second)),
	)

	var countChecks int
	gotCount := countUnreadFiltered(entries, mark, unreadTestNick, func(msg string) bool {
		countChecks++
		return msg != "blocked-spam"
	})
	if gotCount != 2 {
		t.Fatalf("countUnreadFiltered = %d, want 2", gotCount)
	}
	if countChecks != 3 {
		t.Fatalf("countUnreadFiltered ran visible predicate %d times, want 3 (unread peer entries only)", countChecks)
	}

	var newestChecks int
	gotNewest, ok := newestUnreadFiltered(entries, unreadTestNick, mark.Unix(), true, func(msg string) bool {
		newestChecks++
		return msg != "blocked-spam"
	})
	if !ok || gotNewest.Unix() != base.Add(1005*time.Second).Unix() {
		t.Fatalf("newestUnreadFiltered = (%v, %v), want ts=%d", gotNewest, ok, base.Add(1005*time.Second).Unix())
	}
	if newestChecks != 1 {
		t.Fatalf("newestUnreadFiltered ran visible predicate %d times, want 1 (newest visible entry only)", newestChecks)
	}
}

func TestUnreadCacheEvictsSingleEntryNotWholeMap(t *testing.T) {
	s := &StatusServer{}
	st := msgLogStat{name: "a.log", size: 10, modNano: 100}
	for i := 0; i < maxUnreadCacheEntries+5; i++ {
		var id zkidentity.ShortID
		id[0] = byte(i >> 8)
		id[1] = byte(i)
		s.storeUnreadCache(chatRef{id: id}, st, 1, "me", 1, i)
	}
	s.unreadCacheMu.Lock()
	gotLen := len(s.unreadCache)
	s.unreadCacheMu.Unlock()
	if gotLen != maxUnreadCacheEntries {
		t.Fatalf("unreadCache len = %d after overflow, want %d (single-entry eviction)", gotLen, maxUnreadCacheEntries)
	}
}

func TestIndexMsgLogsIndexesGroupchatPrefixedPMNicks(t *testing.T) {
	dir := t.TempDir()
	var pmID, renamedPMID, gcID zkidentity.ShortID
	pmID[0] = 0x11
	renamedPMID[0] = 0x22
	gcID[0] = 0x33

	files := []string{
		"groupchat.alice." + pmID.String() + ".log",
		"bob." + renamedPMID.String() + ".log",
		"groupchat.bob." + renamedPMID.String() + ".log",
		"groupchat.mygc." + gcID.String() + ".log",
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	pmLogs, gcLogs, ok := indexMsgLogs(dir)
	if !ok {
		t.Fatal("indexMsgLogs returned ok=false")
	}

	pmSt, exists := pmLogs[pmID.String()]
	if !exists {
		t.Fatalf("contact with groupchat. nick missing from pmLogs")
	}
	if pmSt.ambiguous || pmSt.name != "groupchat.alice."+pmID.String()+".log" {
		t.Fatalf("unexpected pmLogs[pmID] = %+v", pmSt)
	}

	renamedSt, exists := pmLogs[renamedPMID.String()]
	if !exists || !renamedSt.ambiguous {
		t.Fatalf("renamed contact with both bob.* and groupchat.bob.* logs should be ambiguous, got (%+v, %v)", renamedSt, exists)
	}

	gcSt, exists := gcLogs[gcID.String()]
	if !exists || gcSt.ambiguous || gcSt.name != "groupchat.mygc."+gcID.String()+".log" {
		t.Fatalf("unexpected gcLogs[gcID] = (%+v, %v)", gcSt, exists)
	}
}
