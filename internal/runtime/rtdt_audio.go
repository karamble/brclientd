// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"sync"

	"github.com/companyzero/bisonrelay/rpc"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"
)

// AudioSink receives decrypted Opus frames addressed to a live RTDT
// session. The bridge to the browser registers an AudioSink per session
// when the /rtdt/sessions/{rv}/audio WebSocket is upgraded; until then
// audio frames are dropped silently.
type AudioSink interface {
	OnSpeech(peerID rpc.RTDTPeerID, opus []byte, timestamp uint32)
}

type rtdtFrameKey struct {
	rv   zkidentity.ShortID
	peer rpc.RTDTPeerID
}

const maxLoggedFirstFrames = 4096

// RTDTAudioRouter is the in-process broker between BR's audio callback
// (one process-wide handler set via Config.RTDTRandomStreamHandler) and
// the per-session WebSocket sinks the dashboard's WS proxy upgrades into.
// Routing key is the session RV. A session with no sink simply drops
// frames; that is the steady state for sessions we are joined to but
// have not opened a browser audio tab for.
type RTDTAudioRouter struct {
	log slog.Logger

	mu    sync.RWMutex
	sinks map[zkidentity.ShortID]AudioSink

	// loggedFirstFrames tracks (sessRV, peerID) pairs for which we've
	// already emitted the one-shot "first frame" log line. Used to
	// confirm the BR audio hook is wired without spamming logs at
	// 50 frames/sec/peer.
	loggedMu          sync.Mutex
	loggedFirstFrames map[rtdtFrameKey]struct{}
}

// NewRTDTAudioRouter returns an empty router. Construct once at runtime
// startup and share between the BR client and the status server. The log
// param is used only for the one-shot first-frame validation line.
func NewRTDTAudioRouter(log slog.Logger) *RTDTAudioRouter {
	return &RTDTAudioRouter{
		log:               log,
		sinks:             make(map[zkidentity.ShortID]AudioSink),
		loggedFirstFrames: make(map[rtdtFrameKey]struct{}),
	}
}

// RegisterIfAbsent atomically attaches sink to sessRV only if no sink is
// currently registered. Returns (cleanup, true) on success, or (nil, false)
// without disturbing the active sink if one is already attached.
func (r *RTDTAudioRouter) RegisterIfAbsent(sessRV zkidentity.ShortID, sink AudioSink) (cleanup func(), ok bool) {
	r.mu.Lock()
	if _, exists := r.sinks[sessRV]; exists {
		r.mu.Unlock()
		return nil, false
	}
	r.sinks[sessRV] = sink
	r.mu.Unlock()
	cleanup = func() {
		r.mu.Lock()
		if cur, ok := r.sinks[sessRV]; ok && cur == sink {
			delete(r.sinks, sessRV)
		}
		r.mu.Unlock()
	}
	return cleanup, true
}

// Lookup returns the currently registered sink (or nil) for the session.
// Mostly used by the WS endpoint to reject a second-tab join with 409.
func (r *RTDTAudioRouter) Lookup(sessRV zkidentity.ShortID) AudioSink {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sinks[sessRV]
}

// Dispatch is called by the BR-level audio stream handler for every
// inbound Opus frame. peerID is rpc.RTDTFramedPacket.Source (the publisher
// peer ID). When no sink is registered the frame is dropped rather than
// queued anywhere.
func (r *RTDTAudioRouter) Dispatch(sessRV zkidentity.ShortID, peerID rpc.RTDTPeerID, opus []byte, timestamp uint32) {
	r.logFirstFrame(sessRV, peerID, len(opus))
	r.mu.RLock()
	sink := r.sinks[sessRV]
	r.mu.RUnlock()
	if sink == nil {
		return
	}
	sink.OnSpeech(peerID, opus, timestamp)
}

// logFirstFrame emits an Info log the first time we see audio for a given
// (session, peer) pair. Used for Phase 2 validation that the BR fork's
// Random stream handler is actually firing in production.
func (r *RTDTAudioRouter) logFirstFrame(sessRV zkidentity.ShortID, peerID rpc.RTDTPeerID, n int) {
	if r.log == nil {
		return
	}
	key := rtdtFrameKey{rv: sessRV, peer: peerID}
	r.loggedMu.Lock()
	if _, ok := r.loggedFirstFrames[key]; ok {
		r.loggedMu.Unlock()
		return
	}
	if len(r.loggedFirstFrames) >= maxLoggedFirstFrames {
		for k := range r.loggedFirstFrames {
			delete(r.loggedFirstFrames, k)
			break
		}
	}
	r.loggedFirstFrames[key] = struct{}{}
	r.loggedMu.Unlock()
	r.log.Infof("First RTDT speech packet: session=%s peer=%d size=%dB",
		sessRV.ShortLogID(), peerID, n)
}

// Forget removes per-session first-frame tracking once a session ends.
func (r *RTDTAudioRouter) Forget(sessRV zkidentity.ShortID) {
	if r == nil {
		return
	}
	r.loggedMu.Lock()
	for k := range r.loggedFirstFrames {
		if k.rv == sessRV {
			delete(r.loggedFirstFrames, k)
		}
	}
	r.loggedMu.Unlock()
}

// dispatchCallAudio hands one inbound call frame to the router. A session that
// reports no RV is not routable, so its frames are ignored rather than dropped
// against a zero key that would collide across sessions.
func dispatchCallAudio(router *RTDTAudioRouter, sessRV *zkidentity.ShortID, peerID rpc.RTDTPeerID, opus []byte, timestamp uint32) {
	if router == nil || sessRV == nil {
		return
	}
	router.Dispatch(*sessRV, peerID, opus, timestamp)
}
