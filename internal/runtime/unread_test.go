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
	if got := countUnread(entries, mark, unreadTestNick); got != 2 {
		t.Errorf("after the mark: %d unread, want 2", got)
	}
	// A chat never marked read counts every peer message.
	if got := countUnread(entries, time.Time{}, unreadTestNick); got != 4 {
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
	got, ok := newestUnread(entries, unreadTestNick)
	if !ok || got.Unix() != peer.Unix() {
		t.Fatalf("newest = %v (%v), want the peer message at %v", got, ok, peer)
	}
	if n := countUnread(entries, got, unreadTestNick); n != 0 {
		t.Errorf("%d unread after marking at the newest, want 0", n)
	}
	if _, ok := newestUnread(entries[2:], unreadTestNick); ok {
		t.Error("own and daemon lines alone gave a mark, want none")
	}
}

func TestSeedMarkLeavesMarkedChatsAlone(t *testing.T) {
	now := time.Now()
	entries := []clientdb.PMLogEntry{peerLine("hi", now.Add(-time.Hour)), peerLine("there", now)}
	if got, ok := seedMark(time.Time{}, entries, unreadTestNick); !ok || got.Unix() != now.Unix() {
		t.Errorf("never read: seed %v (%v), want the newest message at %v", got, ok, now)
	}
	if _, ok := seedMark(now.Add(-time.Hour), entries, unreadTestNick); ok {
		t.Error("a chat already marked read was seeded again")
	}
	if _, ok := seedMark(time.Time{}, nil, unreadTestNick); ok {
		t.Error("an empty chat was seeded")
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
	visible := visiblePMEntries(nil, zkidentity.ShortID{}, entries)
	if len(visible) != 1 || visible[0].Message != "hello" {
		t.Fatalf("visible = %+v, want only the chat line", visible)
	}
	if n := countUnread(visible, time.Time{}, unreadTestNick); n != 1 {
		t.Errorf("%d unread, want 1", n)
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
