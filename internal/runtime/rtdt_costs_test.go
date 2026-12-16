// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"testing"
	"time"

	"github.com/companyzero/bisonrelay/client/clientintf"
)

// costPolicy carries the RTDT prices brserver ships with.
func costPolicy() clientintf.ServerPolicy {
	return clientintf.ServerPolicy{
		MilliAtomsPerRTSess:     1000,
		MilliAtomsPerUserRTSess: 1000,
		MilliAtomsGetCookie:     1000,
		MilliAtomsPerUserCookie: 100,
		MilliAtomsRTJoin:        1000,
		MilliAtomsRTPushRate:    100,
		RTPushRateMBytes:        1,
	}
}

func TestCallPricesFollowTheServerPolicy(t *testing.T) {
	p := costPolicy()
	cases := []struct {
		name string
		got  int64
		want int64
	}{
		{"session for two", rtdtCreateCost(p, 2), 3000},
		{"one cookie", rtdtCookieCost(p, 1), 1100},
		{"three cookies", rtdtCookieCost(p, 3), 1300},
		{"join as publisher, two people", rtdtJoinCost(p, 2, true), 1200},
		{"join as publisher, three people", rtdtJoinCost(p, 3, true), 1300},
		{"join without publishing", rtdtJoinCost(p, 2, false), 1000},
		{"1 MB refresh, two people", rtdtRefreshCost(p, 2, 1000000), 1200},
		{"2 MB refresh, two people", rtdtRefreshCost(p, 2, 2000000), 1400},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s: %d milliatoms, want %d", c.name, c.got, c.want)
		}
	}
}

// Before a server session has delivered its policy there is no push rate, and
// a join must price at nothing rather than fail.
func TestCallPricesWithoutAPolicyAreZero(t *testing.T) {
	var p clientintf.ServerPolicy
	if got := rtdtJoinCost(p, 2, true); got != 0 {
		t.Errorf("join priced at %d without a policy, want 0", got)
	}
	if got := rtdtRefreshCost(p, 2, 1000000); got != 0 {
		t.Errorf("refresh priced at %d without a policy, want 0", got)
	}
}

func TestCallCostsAddUpPerCallAndEnd(t *testing.T) {
	c := NewRTDTCallCosts()
	c.Add("aa", 1200)
	if got := c.Add("aa", 300); got != 1500 {
		t.Errorf("Add returned %d, want the running total 1500", got)
	}
	c.Add("bb", 700)
	if got := c.Total("aa"); got != 1500 {
		t.Errorf("call aa totals %d, want 1500", got)
	}
	if got := c.Total("bb"); got != 700 {
		t.Errorf("call bb totals %d, want its own 700", got)
	}

	c.End("aa")
	if got := c.Total("aa"); got != 0 {
		t.Errorf("an ended call still totals %d", got)
	}
	if got := c.Total("bb"); got != 700 {
		t.Errorf("ending aa changed bb to %d", got)
	}
}

func TestCallCostsAreNilSafe(t *testing.T) {
	var c *RTDTCallCosts
	c.Add("aa", 1)
	c.End("aa")
	c.charge(nil, "aa", "join", 1)
	if got := c.Total("aa"); got != 0 {
		t.Errorf("a nil tally totals %d", got)
	}
}

func costEvent(t *testing.T, events <-chan NotifEvent) NotifEvent {
	t.Helper()
	select {
	case evt := <-events:
		return evt
	case <-time.After(time.Second):
		t.Fatal("no rtdt-call-cost event was published")
	}
	return NotifEvent{}
}

func TestChargeTellsEveryTabTheNewTotal(t *testing.T) {
	bus := newNotifBus(nil)
	events, unsub := bus.SubscribeFiltered("rtdt-call-cost")
	defer unsub()
	c := NewRTDTCallCosts()

	c.charge(bus, "aa", "join", 1200)
	c.charge(bus, "aa", "refresh", 1200)
	costEvent(t, events)
	evt := costEvent(t, events)

	want := map[string]any{"sessRV": "aa", "what": "refresh", "paidMAtoms": int64(1200), "totalMAtoms": int64(2400)}
	for k, v := range want {
		if evt.Payload[k] != v {
			t.Errorf("payload %s = %v, want %v", k, evt.Payload[k], v)
		}
	}
}

func TestChargeIgnoresAFreePayment(t *testing.T) {
	bus := newNotifBus(nil)
	events, unsub := bus.SubscribeFiltered("rtdt-call-cost")
	defer unsub()
	c := NewRTDTCallCosts()

	c.charge(bus, "aa", "join", 0)
	select {
	case evt := <-events:
		t.Errorf("a zero charge published %+v", evt.Payload)
	case <-time.After(50 * time.Millisecond):
	}
	if got := c.Total("aa"); got != 0 {
		t.Errorf("a zero charge left a total of %d", got)
	}
}

func costServer(withPolicy bool) *StatusServer {
	tr := NewTracker(nil)
	if withPolicy {
		tr.SetServerPolicy(costPolicy())
	}
	return &StatusServer{Tracker: tr, Notifs: newNotifBus(nil), CallCosts: NewRTDTCallCosts()}
}

// Starting a 1:1 call pays for the session, our own cookie and the callee's.
func TestStartingAnInstantCallChargesSessionAndCookies(t *testing.T) {
	s := costServer(true)
	s.chargeInstantCall("aa", 2, 1)
	if got := s.CallCosts.Total("aa"); got != 5200 {
		t.Errorf("starting a 1:1 call cost %d milliatoms, want 5200", got)
	}
}

func TestInvitingIntoACallChargesTheCookies(t *testing.T) {
	s := costServer(true)
	s.chargeInvite("aa", 2)
	if got := s.CallCosts.Total("aa"); got != 1200 {
		t.Errorf("inviting two people cost %d milliatoms, want 1200", got)
	}
}

// Without a policy nothing is known about the price, so nothing is recorded.
func TestNoPolicyChargesNothing(t *testing.T) {
	s := costServer(false)
	s.chargeInstantCall("aa", 2, 1)
	s.chargeInvite("aa", 1)
	if got := s.CallCosts.Total("aa"); got != 0 {
		t.Errorf("charged %d milliatoms without a server policy", got)
	}
}

// A status server built without a tracker has no policy to price with.
func TestNoTrackerChargesNothing(t *testing.T) {
	s := &StatusServer{Notifs: newNotifBus(nil), CallCosts: NewRTDTCallCosts()}
	s.chargeInvite("aa", 1)
	if got := s.CallCosts.Total("aa"); got != 0 {
		t.Errorf("charged %d milliatoms without a tracker", got)
	}
}
