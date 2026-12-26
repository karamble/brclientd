// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/companyzero/bisonrelay/rpc"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/gorilla/websocket"
)

// Wire frame format for /rtdt/sessions/{rv}/audio:
//
//	+---------+-----------+--------------+-----------------+
//	| ver (1) | dir (1)   | peerID (4)BE | opus payload    |
//	+---------+-----------+--------------+-----------------+
//
// ver  = 0x01
// dir  = 0x01 inbound (server -> browser; peerID is the publisher)
//
//	= 0x02 outbound (browser -> server; peerID ignored, brclientd is
//	                 always the publisher because the BR identity is
//	                 single-tenant per daemon)
const (
	rtdtFrameVersion    byte = 0x01
	rtdtFrameDirInbound byte = 0x01
	rtdtFrameDirOutbnd  byte = 0x02
	rtdtFrameHeaderLen       = 6 // ver + dir + peerID(BE32)
)

// rtdtAudioUpgrader is the websocket upgrader used for the audio bridge.
// Origin is permissive because the dashboard always proxies through its
// own server; brclientd is only reachable over mTLS from a small set of
// in-cluster hosts.
var rtdtAudioUpgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

const (
	// rtdtWSWriteQueueCap bounds queued inbound audio frames (~640 ms at
	// 20 ms/frame). OnSpeech drops frames when full rather than blocking
	// Bison Relay's RTDT receive goroutine on slow WebSocket I/O.
	rtdtWSWriteQueueCap = 32
	rtdtWSWriteDeadline = 500 * time.Millisecond
	rtdtWSPingDeadline  = 5 * time.Second
)

// wsAudioSink adapts a *websocket.Conn into the AudioSink interface so
// the router can deliver inbound Opus frames to the browser. OnSpeech
// performs a non-blocking enqueue into frames; a single writer goroutine
// in serveRTDTAudioConn owns all WriteMessage calls (binary frames and
// periodic Ping heartbeats).
type wsAudioSink struct {
	conn   *websocket.Conn
	frames chan []byte
	// once closed, OnSpeech becomes a no-op and the writer exits so a slow
	// goroutine can't write to a torn-down conn.
	closeOnce sync.Once
	closed    chan struct{}
}

func newWSAudioSink(conn *websocket.Conn) *wsAudioSink {
	return &wsAudioSink{
		conn:   conn,
		frames: make(chan []byte, rtdtWSWriteQueueCap),
		closed: make(chan struct{}),
	}
}

func (s *wsAudioSink) close() {
	s.closeOnce.Do(func() { close(s.closed) })
}

func (s *wsAudioSink) OnSpeech(peerID rpc.RTDTPeerID, opus []byte, timestamp uint32) {
	select {
	case <-s.closed:
		return
	default:
	}

	buf := make([]byte, rtdtFrameHeaderLen+len(opus))
	buf[0] = rtdtFrameVersion
	buf[1] = rtdtFrameDirInbound
	binary.BigEndian.PutUint32(buf[2:6], uint32(peerID))
	copy(buf[rtdtFrameHeaderLen:], opus)

	// Non-blocking enqueue: if the browser falls behind, drop the frame
	// immediately rather than stall BR's RTDT receive goroutine.
	select {
	case <-s.closed:
	case s.frames <- buf:
	default:
	}
}

// Heartbeat / liveness timings for the RTDT audio WebSocket. Declared as vars
// so tests can shrink them.
var (
	rtdtWSPingInterval = 30 * time.Second
	rtdtWSPongWait     = 75 * time.Second
)

// handleRTDTAudioWS upgrades to a binary WebSocket for one specific RTDT
// session. Both directions multiplex on the same conn using the frame
// format above. Cleanup teardowns:
//   - Register/Unregister the WS as the AudioRouter sink (only one per rv;
//     second tab gets 409)
//   - Outbound pump runs in a goroutine, reads WS frames, calls
//     SendRandomData on the live BR session
//   - On WS close or context done, both pumps exit and the sink unregisters
func (s *StatusServer) handleRTDTAudioWS(w http.ResponseWriter, r *http.Request, rv zkidentity.ShortID) {
	if s.Log != nil {
		s.Log.Infof("RTDT audio: upgrade request rv=%s upgrade-hdr=%q", rv.ShortLogID(), r.Header.Get("Upgrade"))
	}
	c := s.currentClient()
	if c == nil {
		if s.Log != nil {
			s.Log.Warnf("RTDT audio: BR client not yet running rv=%s", rv.ShortLogID())
		}
		http.Error(w, "BR client not yet running", http.StatusServiceUnavailable)
		return
	}
	if s.AudioRouter == nil {
		if s.Log != nil {
			s.Log.Warnf("RTDT audio: audio router not configured rv=%s", rv.ShortLogID())
		}
		http.Error(w, "audio router not configured", http.StatusInternalServerError)
		return
	}
	liveSess := c.GetLiveRTSession(&rv)
	if liveSess == nil || liveSess.RTSess == nil {
		if s.Log != nil {
			s.Log.Warnf("RTDT audio: session not live rv=%s liveSessNil=%v", rv.ShortLogID(), liveSess == nil)
		}
		http.Error(w, "session not live; call /join first", http.StatusConflict)
		return
	}

	// Refuse a second simultaneous tab on the same session. The router's
	// Lookup is best-effort (we re-check under Register's lock below).
	if s.AudioRouter.Lookup(rv) != nil {
		if s.Log != nil {
			s.Log.Warnf("RTDT audio: already attached rv=%s", rv.ShortLogID())
		}
		http.Error(w, "audio session already attached in another tab", http.StatusConflict)
		return
	}

	conn, err := rtdtAudioUpgrader.Upgrade(w, r, nil)
	if err != nil {
		if s.Log != nil {
			s.Log.Warnf("RTDT audio: upgrade failed rv=%s err=%v", rv.ShortLogID(), err)
		}
		// Upgrader already wrote the error response.
		return
	}
	// A frame larger than this carries opus no RTDT message could hold.
	conn.SetReadLimit(brRTDTMaxMessageBytes)
	if s.Log != nil {
		s.Log.Infof("RTDT audio: WS upgraded + sink registered rv=%s", rv.ShortLogID())
	}

	s.serveRTDTAudioConn(r.Context(), conn, rv, func(ctx context.Context, opus []byte, ts uint32) (bool, error) {
		// Resolve the session per frame instead of capturing it once: leaving
		// and rejoining builds a fresh session object, and a captured one
		// would report itself left for as long as the socket stayed open.
		cur := c.GetLiveRTSession(&rv)
		if cur == nil || cur.RTSess == nil {
			return false, nil
		}
		// Call audio goes out on the Random stream, the one a dcrpulse peer
		// can receive on. bruig and brclient listen only on Speech and so
		// hear nothing from us; sending both streams would cover them at the
		// cost of draining a session's prepaid allowance twice as fast.
		return true, cur.RTSess.SendRandomData(ctx, opus, ts)
	})
}

func (s *StatusServer) serveRTDTAudioConn(reqCtx context.Context, conn *websocket.Conn, rv zkidentity.ShortID,
	sendFn func(ctx context.Context, opus []byte, ts uint32) (live bool, err error)) {

	sink := newWSAudioSink(conn)
	cleanupSink, ok := s.AudioRouter.RegisterIfAbsent(rv, sink)
	if !ok {
		// Race lost: another tab attached between the Lookup above and
		// RegisterIfAbsent. Do not disturb the active sink.
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "already attached"),
			time.Now().Add(time.Second))
		_ = conn.Close()
		return
	}

	// Outbound state: a frame-counted timestamp (mirroring bruig's
	// internal/audio/streams.go:201). Starts at 0, advances by 20 per
	// packet sent.
	var outTS uint32
	ctx, cancel := context.WithCancel(reqCtx)
	defer cancel()

	pingInterval := rtdtWSPingInterval
	pongWait := rtdtWSPongWait

	// Enforce a rolling read deadline refreshed by client Pong frames so a
	// half-open TCP drop cannot wedge the session's audio slot indefinitely.
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	var bgWG sync.WaitGroup

	// Close conn whenever the context cancels, server stops, or OnSpeech
	// closes the sink on write timeout so conn.ReadMessage unblocks and runs
	// cleanupSink immediately.
	stop := s.stopping()
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		select {
		case <-ctx.Done():
		case <-sink.closed:
		case <-stop:
		}
		cancel()
		_ = conn.Close()
	}()

	// Single writer goroutine owns all WriteMessage calls on conn (inbound
	// audio frames and periodic Ping heartbeats). On any write error or
	// deadline expiry it closes the sink and cancels ctx so the read loop
	// unblocks and frees the audio slot immediately.
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		t := time.NewTicker(pingInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sink.closed:
				return
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-sink.closed:
				return
			case frame := <-sink.frames:
				_ = conn.SetWriteDeadline(time.Now().Add(rtdtWSWriteDeadline))
				if err := conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
					sink.close()
					cancel()
					return
				}
			case <-t.C:
				_ = conn.SetWriteDeadline(time.Now().Add(rtdtWSPingDeadline))
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					sink.close()
					cancel()
					return
				}
			}
		}
	}()

	var warnedNoSession bool
	for {
		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			// Normal close or browser refresh both land here.
			break
		}
		if msgType != websocket.BinaryMessage {
			continue
		}
		if len(payload) < rtdtFrameHeaderLen || payload[0] != rtdtFrameVersion {
			continue
		}
		if payload[1] != rtdtFrameDirOutbnd {
			// Browsers should only send outbound frames; ignore stray
			// inbound replays rather than disconnecting.
			continue
		}
		opus := payload[rtdtFrameHeaderLen:]
		if len(opus) == 0 {
			continue
		}
		live, err := sendFn(ctx, opus, outTS)
		if !live {
			// Ride out the gap rather than tearing the socket down; one
			// dropped 20 ms frame is inaudible.
			if !warnedNoSession && s.Log != nil {
				s.Log.Warnf("RTDT audio: session not live, dropping frames rv=%s", rv.ShortLogID())
			}
			warnedNoSession = true
			continue
		}
		warnedNoSession = false
		if err != nil {
			// Fails once the session is torn down or the datagram write
			// errors; allowance is settled asynchronously and never
			// surfaces here.
			if s.Log != nil && !errors.Is(err, context.Canceled) {
				s.Log.Warnf("SendRandomData session=%s err=%v", rv.ShortLogID(), err)
			}
			break
		}
		outTS += 20
	}

	cancel()
	sink.close()
	cleanupSink()
	_ = conn.Close()
	bgWG.Wait()
}
