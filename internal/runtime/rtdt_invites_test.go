// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/companyzero/bisonrelay/client/clientdb"
)

func inv(rv string, receivedMs int64) RTDTInvite {
	return RTDTInvite{SessRV: rv, Inviter: "u-" + rv, ReceivedMs: receivedMs}
}

// The whole point of the store is that a call which arrived while no browser
// was open is still there to answer when one opens.
func TestInviteStoreKeepsAnInviteUntilItIsAnswered(t *testing.T) {
	s := NewRTDTInviteStore()
	s.Add(inv("aa", 100))

	if got := len(s.List()); got != 1 {
		t.Fatalf("listed %d invites, want the one that arrived", got)
	}

	s.Remove("aa")
	if got := s.List(); len(got) != 0 {
		t.Errorf("an answered invite is still offered: %+v", got)
	}
}

// A re-sent invite must not stack a second call for the same session.
func TestInviteStoreCollapsesARepeatedInvite(t *testing.T) {
	s := NewRTDTInviteStore()
	s.Add(inv("aa", 100))
	s.Add(RTDTInvite{SessRV: "aa", Inviter: "u-aa", InviterNick: "later", ReceivedMs: 200})

	got := s.List()
	if len(got) != 1 {
		t.Fatalf("listed %d invites, want 1 for a single session", len(got))
	}
	if got[0].InviterNick != "later" {
		t.Errorf("kept the stale copy (nick %q), want the most recent invite", got[0].InviterNick)
	}
}

// The newest call belongs at the top; that is the one the user is being rung
// for right now.
func TestInviteStoreListsNewestFirst(t *testing.T) {
	s := NewRTDTInviteStore()
	s.Add(inv("old", 100))
	s.Add(inv("new", 300))
	s.Add(inv("mid", 200))

	got := s.List()
	if len(got) != 3 {
		t.Fatalf("listed %d invites, want 3", len(got))
	}
	for i, want := range []string{"new", "mid", "old"} {
		if got[i].SessRV != want {
			t.Errorf("position %d is %q, want %q (newest first)", i, got[i].SessRV, want)
		}
	}
}

// The BR client calls into this before the store exists in some start-up
// orderings, and a dropped call is better than a crashed daemon.
func TestInviteStoreToleratesBeingAbsent(t *testing.T) {
	var s *RTDTInviteStore
	s.Add(inv("aa", 100))
	s.Remove("aa")
	if got := s.List(); got != nil {
		t.Errorf("a nil store listed %+v, want nothing", got)
	}
}

// Joining before the first session update arrives caches the other side as
// unkeyed, and Bison Relay never revisits that, so the call is silent one way
// for as long as it lasts.
func TestKeysNotArrivedGuardsTheGenerationZeroWindow(t *testing.T) {
	if !keysNotArrived(&clientdb.RTDTSession{}) {
		t.Error("a session still on generation 0 was treated as joinable")
	}

	updated := &clientdb.RTDTSession{}
	updated.Metadata.Generation = 1
	if keysNotArrived(updated) {
		t.Error("a session that has had an update was refused; the keys are in by then")
	}
}

// The caller only reaches the guard when the lookup succeeded, but a nil
// session must not read as "keys arrived" either way.
func TestKeysNotArrivedTreatsAMissingSessionAsNotBlocking(t *testing.T) {
	if keysNotArrived(nil) {
		t.Error("a missing session blocked the join; it has no generation to judge")
	}
}

// Answering or declining in one tab has to reach every other open tab, or
// those keep ringing for a call that is already settled.
func TestInviteAnsweredDropsTheInviteAndTellsEveryTab(t *testing.T) {
	s := &StatusServer{Invites: NewRTDTInviteStore(), Notifs: newNotifBus(nil)}
	s.Invites.Add(inv("aa", 100))
	events, unsub := s.Notifs.SubscribeFiltered("rtdt-invite-removed")
	defer unsub()

	s.inviteAnswered("aa", "declined")

	if got := s.Invites.List(); len(got) != 0 {
		t.Errorf("a declined invite is still offered: %+v", got)
	}
	select {
	case evt := <-events:
		if evt.Payload["sessRV"] != "aa" || evt.Payload["reason"] != "declined" {
			t.Errorf("event payload %+v, want sessRV aa and reason declined", evt.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("no rtdt-invite-removed event reached the other tabs")
	}
}

// Declining an invite Bison Relay already dropped (answered or declined
// elsewhere) is what the user asked for, not a failure; anything else is.
func TestDeclineGoneOnlyForgivesAMissingInvite(t *testing.T) {
	if err := declineGone(fmt.Errorf("read: %w", clientdb.ErrNotFound)); err != nil {
		t.Errorf("a missing invite failed the decline: %v", err)
	}
	other := errors.New("send queue full")
	if err := declineGone(other); !errors.Is(err, other) {
		t.Errorf("a real failure was swallowed: got %v", err)
	}
}
