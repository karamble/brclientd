// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"sync"

	"github.com/companyzero/bisonrelay/client/clientintf"
)

// RTDTCallCosts keeps what the local client paid the relay for each call it is
// in, in milliatoms. Bison Relay pays for calls over Lightning without
// reporting the amounts, so each payment is priced from the server policy at
// the moment Bison Relay makes it.
type RTDTCallCosts struct {
	mu    sync.Mutex
	calls map[string]int64
}

// NewRTDTCallCosts returns an empty tally, shared between the BR client, which
// sees joins and refreshes, and the status server, which sees the rest.
func NewRTDTCallCosts() *RTDTCallCosts {
	return &RTDTCallCosts{calls: make(map[string]int64)}
}

// Add records a payment for the call and returns the call's new total.
func (c *RTDTCallCosts) Add(sessRV string, matoms int64) int64 {
	if c == nil || sessRV == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls[sessRV] += matoms
	return c.calls[sessRV]
}

// Total is what the call has cost so far.
func (c *RTDTCallCosts) Total(sessRV string) int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[sessRV]
}

// End forgets a call once it is over, so a later call in the same room starts
// from zero.
func (c *RTDTCallCosts) End(sessRV string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.calls, sessRV)
}

// charge records one payment and tells every tab the call's new total.
func (c *RTDTCallCosts) charge(notifs *notifBus, sessRV, what string, matoms int64) {
	if c == nil || matoms <= 0 {
		return
	}
	total := c.Add(sessRV, matoms)
	if notifs == nil {
		return
	}
	notifs.Publish(NotifEvent{
		Type: "rtdt-call-cost",
		Payload: map[string]any{
			"sessRV":      sessRV,
			"what":        what,
			"paidMAtoms":  matoms,
			"totalMAtoms": total,
		},
	})
}

// rtdtCreateCost and rtdtCookieCost mirror bisonrelay's rtdtsessmanager
// createSession and getCookie, which price these inline.
func rtdtCreateCost(p clientintf.ServerPolicy, size uint32) int64 {
	return int64(p.MilliAtomsPerRTSess + p.MilliAtomsPerUserRTSess*uint64(size))
}

func rtdtCookieCost(p clientintf.ServerPolicy, peers int) int64 {
	return int64(p.MilliAtomsGetCookie + p.MilliAtomsPerUserCookie*uint64(peers))
}

// rtdtJoinCost prices a live join. A publisher joins with 1 MB of send
// allowance (bisonrelay's mbytesPublisher), anyone else with none.
func rtdtJoinCost(p clientintf.ServerPolicy, size uint32, publisher bool) int64 {
	var mb uint32
	if publisher {
		mb = 1
	}
	v, err := p.CalcRTPushMAtoms(size, mb)
	if err != nil {
		return 0
	}
	return v
}

// rtdtRefreshCost prices an allowance refresh, which Bison Relay reports in
// bytes added.
func rtdtRefreshCost(p clientintf.ServerPolicy, size uint32, addBytes uint64) int64 {
	v, err := p.CalcRTPushMAtoms(size, uint32(addBytes/1000000))
	if err != nil {
		return 0
	}
	return v
}

// rtdtPolicy is the server policy calls are paid with, once a session has
// delivered one.
func (s *StatusServer) rtdtPolicy() (clientintf.ServerPolicy, bool) {
	if s.Tracker == nil {
		return clientintf.ServerPolicy{}, false
	}
	return s.Tracker.ServerPolicySnapshot()
}

// chargeInstantCall records what starting an instant call paid: the session,
// our own appointment cookie and the invitees' cookies.
func (s *StatusServer) chargeInstantCall(sessRV string, size uint32, invitees int) {
	p, ok := s.rtdtPolicy()
	if !ok {
		return
	}
	s.CallCosts.charge(s.Notifs, sessRV, "create", rtdtCreateCost(p, size)+rtdtCookieCost(p, 1))
	s.CallCosts.charge(s.Notifs, sessRV, "invite", rtdtCookieCost(p, invitees))
}

// chargeInvite records the cookies bought to invite more people into a call.
func (s *StatusServer) chargeInvite(sessRV string, invitees int) {
	p, ok := s.rtdtPolicy()
	if !ok {
		return
	}
	s.CallCosts.charge(s.Notifs, sessRV, "invite", rtdtCookieCost(p, invitees))
}
