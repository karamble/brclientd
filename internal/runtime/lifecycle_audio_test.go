// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/companyzero/bisonrelay/client/clientdb"
	"github.com/companyzero/bisonrelay/rpc"
	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"
	"github.com/gorilla/websocket"

	"github.com/karamble/brclientd/internal/certgen"
	"github.com/karamble/brclientd/internal/identity"
)

func TestWSAudioSinkCloseConcurrentSafe(t *testing.T) {
	sink := newWSAudioSink(nil)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sink.close()
		}()
	}
	wg.Wait()
	select {
	case <-sink.closed:
	default:
		t.Fatal("sink.closed was not closed")
	}
}

func TestRTDTAudioRouterRegisterIfAbsentAndForget(t *testing.T) {
	router := NewRTDTAudioRouter(slog.Disabled)
	var rv zkidentity.ShortID
	rv[0] = 0x42

	var wins atomic.Int32
	var wg sync.WaitGroup
	cleanups := make(chan func(), 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cleanup, ok := router.RegisterIfAbsent(rv, &recordingSink{}); ok {
				wins.Add(1)
				cleanups <- cleanup
			}
		}()
	}
	wg.Wait()
	close(cleanups)

	if wins.Load() != 1 {
		t.Fatalf("RegisterIfAbsent winners = %d, want 1", wins.Load())
	}
	for fn := range cleanups {
		fn()
	}
	if router.Lookup(rv) != nil {
		t.Fatal("sink still registered after cleanup")
	}

	// Verify logFirstFrame + Forget track and prune entries cleanly.
	router.Dispatch(rv, 7, []byte{1, 2, 3}, 20)
	router.loggedMu.Lock()
	before := len(router.loggedFirstFrames)
	router.loggedMu.Unlock()
	if before != 1 {
		t.Fatalf("loggedFirstFrames = %d, want 1", before)
	}
	router.Forget(rv)
	router.loggedMu.Lock()
	after := len(router.loggedFirstFrames)
	router.loggedMu.Unlock()
	if after != 0 {
		t.Fatalf("loggedFirstFrames after Forget = %d, want 0", after)
	}
}

func TestRTDTInviteStoreBoundsAndClampsDescription(t *testing.T) {
	s := NewRTDTInviteStore()
	for i := 0; i < maxPendingRTDTInvites+40; i++ {
		s.Add(RTDTInvite{
			SessRV:      fmt.Sprintf("rv-%04d", i),
			Description: strings.Repeat("é", maxRTDTInviteDescLen+50),
			ReceivedMs:  int64(i + 1),
		})
	}
	list := s.List()
	if len(list) != maxPendingRTDTInvites {
		t.Fatalf("invite count = %d, want %d", len(list), maxPendingRTDTInvites)
	}
	// Oldest (ReceivedMs 1..40) must have been evicted; newest retained.
	if list[0].ReceivedMs != int64(maxPendingRTDTInvites+40) {
		t.Fatalf("newest ReceivedMs = %d, want %d", list[0].ReceivedMs, maxPendingRTDTInvites+40)
	}
	if list[len(list)-1].ReceivedMs != 41 {
		t.Fatalf("oldest retained ReceivedMs = %d, want 41", list[len(list)-1].ReceivedMs)
	}
	if !utf8.ValidString(list[0].Description) || len([]rune(list[0].Description)) != maxRTDTInviteDescLen {
		t.Fatalf("description rune len = %d, valid=%v", len([]rune(list[0].Description)), utf8.ValidString(list[0].Description))
	}
}

func TestRTDTAudioWSUnregistersOnSinkCloseAndPongTimeout(t *testing.T) {
	oldPing, oldPong := rtdtWSPingInterval, rtdtWSPongWait
	rtdtWSPingInterval = 20 * time.Millisecond
	rtdtWSPongWait = 80 * time.Millisecond
	t.Cleanup(func() {
		rtdtWSPingInterval, rtdtWSPongWait = oldPing, oldPong
	})

	var rv zkidentity.ShortID
	rv[0] = 0x55
	router := NewRTDTAudioRouter(slog.Disabled)
	srv := &StatusServer{Log: slog.Disabled, AudioRouter: router}

	handlerDone := make(chan struct{}, 2)
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := rtdtAudioUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		srv.serveRTDTAudioConn(r.Context(), conn, rv, func(context.Context, []byte, uint32) (bool, error) {
			return true, nil
		})
		handlerDone <- struct{}{}
	}))
	defer wsSrv.Close()
	wsURL := "ws" + strings.TrimPrefix(wsSrv.URL, "http")

	// Case 1: sink.close() (as triggered by OnSpeech write timeout) must unblock
	// conn.ReadMessage and unregister the sink immediately.
	c1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()

	deadline := time.Now().Add(time.Second)
	for router.Lookup(rv) == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	sink, ok := router.Lookup(rv).(*wsAudioSink)
	if !ok || sink == nil {
		t.Fatal("sink was not registered")
	}
	sink.close()

	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("serveRTDTAudioConn stayed blocked after sink.close()")
	}
	if router.Lookup(rv) != nil {
		t.Fatal("sink still registered after sink.close()")
	}

	// Case 2: silent peer that never responds to Ping (no ReadMessage on client
	// side to auto-reply Pong) must time out after rtdtWSPongWait and free slot.
	c2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("serveRTDTAudioConn did not time out silent peer without Pong")
	}
	if router.Lookup(rv) != nil {
		t.Fatal("sink still registered after Pong timeout")
	}
}

func TestWSAudioSinkNonBlockingOnFullQueueAndDeliversLiveFrames(t *testing.T) {
	// Part 1: filling past rtdtWSWriteQueueCap without a consumer must never
	// block OnSpeech (the RTDT packet-receive callback).
	sink := newWSAudioSink(nil)
	start := time.Now()
	for i := 0; i < rtdtWSWriteQueueCap+100; i++ {
		sink.OnSpeech(rpc.RTDTPeerID(i), []byte{0x01, 0x02, 0x03}, uint32(i*20))
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("OnSpeech blocked for %v on full queue, want non-blocking drop", elapsed)
	}
	if got := len(sink.frames); got != rtdtWSWriteQueueCap {
		t.Fatalf("queued frames = %d, want %d", got, rtdtWSWriteQueueCap)
	}

	// Part 2: live serveRTDTAudioConn writer goroutine drains queued frames
	// sequentially over WebSocket alongside Ping ticks.
	oldPing, oldPong := rtdtWSPingInterval, rtdtWSPongWait
	rtdtWSPingInterval = 25 * time.Millisecond
	rtdtWSPongWait = 2 * time.Second
	t.Cleanup(func() {
		rtdtWSPingInterval, rtdtWSPongWait = oldPing, oldPong
	})

	var rv zkidentity.ShortID
	rv[0] = 0x77
	router := NewRTDTAudioRouter(slog.Disabled)
	srv := &StatusServer{Log: slog.Disabled, AudioRouter: router}

	handlerDone := make(chan struct{}, 1)
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := rtdtAudioUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		srv.serveRTDTAudioConn(r.Context(), conn, rv, func(context.Context, []byte, uint32) (bool, error) {
			return true, nil
		})
		handlerDone <- struct{}{}
	}))
	defer wsSrv.Close()

	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(wsSrv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	deadline := time.Now().Add(time.Second)
	for router.Lookup(rv) == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	liveSink, ok := router.Lookup(rv).(*wsAudioSink)
	if !ok || liveSink == nil {
		t.Fatal("live sink was not registered")
	}

	wantPayload := []byte("opus-frame-bytes")
	const wantPeer rpc.RTDTPeerID = 0x01020304
	liveSink.OnSpeech(wantPeer, wantPayload, 20)

	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	msgType, frame, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("client ReadMessage: %v", err)
	}
	if msgType != websocket.BinaryMessage {
		t.Fatalf("msgType = %d, want BinaryMessage", msgType)
	}
	if len(frame) != rtdtFrameHeaderLen+len(wantPayload) {
		t.Fatalf("frame len = %d, want %d", len(frame), rtdtFrameHeaderLen+len(wantPayload))
	}
	if frame[0] != rtdtFrameVersion || frame[1] != rtdtFrameDirInbound {
		t.Fatalf("frame header = [%#x %#x], want [%#x %#x]", frame[0], frame[1], rtdtFrameVersion, rtdtFrameDirInbound)
	}
	if gotPeer := rpc.RTDTPeerID(binary.BigEndian.Uint32(frame[2:6])); gotPeer != wantPeer {
		t.Fatalf("peer = %#x, want %#x", gotPeer, wantPeer)
	}
	if !bytes.Equal(frame[rtdtFrameHeaderLen:], wantPayload) {
		t.Fatalf("payload = %q, want %q", frame[rtdtFrameHeaderLen:], wantPayload)
	}

	_ = c.Close()
	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("serveRTDTAudioConn did not exit after client close")
	}
}

func TestWriteSafePeerEmbedResponseBlocksXSS(t *testing.T) {
	// Active HTML payload must be served as octet-stream + attachment + nosniff.
	rec := httptest.NewRecorder()
	writeSafePeerEmbedResponse(rec, []byte("<html><script>alert(1)</script></html>"))
	if got := rec.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("HTML Content-Type = %q, want application/octet-stream", got)
	}
	if got := rec.Header().Get("Content-Disposition"); got != "attachment" {
		t.Errorf("HTML Content-Disposition = %q, want attachment", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}

	// SVG payload must also be forced to attachment.
	recSVG := httptest.NewRecorder()
	writeSafePeerEmbedResponse(recSVG, []byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"/>`))
	if got := recSVG.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("SVG Content-Type = %q, want application/octet-stream", got)
	}

	// Real PNG bytes are served inline with image/png + nosniff.
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}
	recPNG := httptest.NewRecorder()
	writeSafePeerEmbedResponse(recPNG, pngBytes)
	if got := recPNG.Header().Get("Content-Type"); got != "image/png" {
		t.Errorf("PNG Content-Type = %q, want image/png", got)
	}
	if got := recPNG.Header().Get("Content-Disposition"); got != "" {
		t.Errorf("PNG Content-Disposition = %q, want empty", got)
	}
}

func TestBuildBRDownloadTagStripsBreakoutChars(t *testing.T) {
	tag := buildBRDownloadTag("ali]--ce,=", "inv[1].pdf]-- spoof\r\nline", 42)
	if !strings.HasPrefix(tag, "--download[") || !strings.HasSuffix(tag, "]--") {
		t.Fatalf("malformed tag: %q", tag)
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(tag, "--download["), "]--")
	if strings.ContainsAny(inner, "[]\r\n") {
		t.Fatalf("breakout chars remained in tag inner: %q", inner)
	}
	if strings.Count(tag, "]--") != 1 {
		t.Fatalf("tag has premature closing delimiter: %q", tag)
	}
}

func TestSanitizeUploadNameAndConcurrentStoreUpload(t *testing.T) {
	for _, bad := range []string{"", ".", "..", "..!", ".!", "///", " !@# "} {
		if got := sanitizeUploadName(bad); got != "" {
			t.Errorf("sanitizeUploadName(%q) = %q, want empty", bad, got)
		}
	}
	if got := sanitizeUploadName("photo_1.png"); got != "photo_1.png" {
		t.Errorf("sanitizeUploadName(photo_1.png) = %q", got)
	}

	dir := t.TempDir()
	const n = 8
	paths := make(chan string, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p, err := storeUpload(dir, "photo.jpg", strings.NewReader(fmt.Sprintf("img-%d", id)))
			if err != nil {
				errs <- err
				return
			}
			paths <- p
		}(i)
	}
	wg.Wait()
	close(paths)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent storeUpload failed: %v", err)
	}
	seen := map[string]bool{}
	for p := range paths {
		if seen[p] {
			t.Fatalf("duplicate upload path %q", p)
		}
		seen[p] = true
	}
	if len(seen) != n {
		t.Fatalf("got %d unique paths, want %d", len(seen), n)
	}
}

func TestResolveDownloadRelContainment(t *testing.T) {
	dataDir := t.TempDir()
	dlRoot := identity.PathsIn(dataDir).DownloadsRoot
	var fid, uid zkidentity.ShortID
	fid[0] = 0x11
	uid[0] = 0x22

	goodPath := filepath.Join(dlRoot, "alice", "file.txt")
	downloads := []clientdb.FileDownload{
		{FID: fid, UID: uid, DiskPath: goodPath, Metadata: &rpc.FileMetadata{Filename: "file.txt"}},
	}
	root, rel, name, found, err := resolveDownloadRel(downloads, dataDir, fid.String(), "")
	if err != nil || !found || root != filepath.Clean(dlRoot) || rel != "alice/file.txt" || name != "file.txt" {
		t.Fatalf("good path: root=%q rel=%q name=%q found=%v err=%v", root, rel, name, found, err)
	}

	// Path escaping DownloadsRoot must be rejected.
	downloads[0].DiskPath = filepath.Join(dataDir, "rpc", "rpc-ca.key")
	if _, _, _, found, err := resolveDownloadRel(downloads, dataDir, fid.String(), ""); !found || err == nil {
		t.Fatalf("expected containment error for outside path: found=%v err=%v", found, err)
	}
}

func TestResolveDownloadRelSkipsEmptyAndPrefersExisting(t *testing.T) {
	dataDir := t.TempDir()
	dlRoot := identity.PathsIn(dataDir).DownloadsRoot
	var fid, uid1, uid2 zkidentity.ShortID
	fid[0] = 0x11
	uid1[0] = 0x22
	uid2[0] = 0x33

	livePath := filepath.Join(dlRoot, "bob", "report.pdf")
	if err := os.MkdirAll(filepath.Dir(livePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(livePath, []byte("pdf"), 0o600); err != nil {
		t.Fatal(err)
	}
	deletedPath := filepath.Join(dlRoot, "alice", "report.pdf")

	// Case 1: first entry is in-flight (empty DiskPath), second is completed.
	downloads := []clientdb.FileDownload{
		{FID: fid, UID: uid1, DiskPath: ""},
		{FID: fid, UID: uid2, DiskPath: livePath, Metadata: &rpc.FileMetadata{Filename: "report.pdf"}},
	}
	_, rel, name, found, err := resolveDownloadRel(downloads, dataDir, fid.String(), "")
	if err != nil || !found || rel != "bob/report.pdf" || name != "report.pdf" {
		t.Fatalf("empty-first: rel=%q name=%q found=%v err=%v", rel, name, found, err)
	}

	// Case 2: first entry's file was deleted from disk, second exists on disk.
	downloads[0].DiskPath = deletedPath
	downloads[0].Metadata = &rpc.FileMetadata{Filename: "report.pdf"}
	_, rel, _, found, err = resolveDownloadRel(downloads, dataDir, fid.String(), "")
	if err != nil || !found || rel != "bob/report.pdf" {
		t.Fatalf("deleted-first (no uid): rel=%q found=%v err=%v, want bob/report.pdf", rel, found, err)
	}

	// Case 3: explicit uid1 still selects uid1's record.
	_, rel, _, found, err = resolveDownloadRel(downloads, dataDir, fid.String(), uid1.String())
	if err != nil || !found || rel != "alice/report.pdf" {
		t.Fatalf("explicit uid1: rel=%q found=%v err=%v, want alice/report.pdf", rel, found, err)
	}
}

func TestServeDownloadFileBlocksActiveHTMLAndSVG(t *testing.T) {
	now := time.Now()

	// HTML download must be forced to attachment + octet-stream + CSP sandbox.
	htmlBytes := []byte("<!doctype html><html><script>alert(1)</script></html>")
	recHTML := httptest.NewRecorder()
	serveDownloadFile(recHTML, httptest.NewRequest(http.MethodGet, "/content/file", nil), bytes.NewReader(htmlBytes), now, "payload.html")
	if got := recHTML.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("HTML Content-Type = %q, want application/octet-stream", got)
	}
	if got := recHTML.Header().Get("Content-Disposition"); !strings.HasPrefix(got, "attachment;") {
		t.Errorf("HTML Content-Disposition = %q, want attachment", got)
	}
	if got := recHTML.Header().Get("Content-Security-Policy"); got != "default-src 'none'; sandbox" {
		t.Errorf("HTML CSP = %q, want default-src 'none'; sandbox", got)
	}
	if !bytes.Equal(recHTML.Body.Bytes(), htmlBytes) {
		t.Errorf("HTML body corrupted: got %q", recHTML.Body.Bytes())
	}

	// SVG download must also be forced to attachment + octet-stream + CSP sandbox.
	svgBytes := []byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"/>`)
	recSVG := httptest.NewRecorder()
	serveDownloadFile(recSVG, httptest.NewRequest(http.MethodGet, "/content/file", nil), bytes.NewReader(svgBytes), now, "chart.svg")
	if got := recSVG.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("SVG Content-Type = %q, want application/octet-stream", got)
	}
	if got := recSVG.Header().Get("Content-Disposition"); !strings.HasPrefix(got, "attachment;") {
		t.Errorf("SVG Content-Disposition = %q, want attachment", got)
	}

	// Real PNG download stays inline with image/png + CSP + nosniff.
	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}
	recPNG := httptest.NewRecorder()
	serveDownloadFile(recPNG, httptest.NewRequest(http.MethodGet, "/content/file", nil), bytes.NewReader(pngBytes), now, "photo.png")
	if got := recPNG.Header().Get("Content-Type"); got != "image/png" {
		t.Errorf("PNG Content-Type = %q, want image/png", got)
	}
	if got := recPNG.Header().Get("Content-Disposition"); !strings.HasPrefix(got, "inline;") {
		t.Errorf("PNG Content-Disposition = %q, want inline", got)
	}
	if got := recPNG.Header().Get("Content-Security-Policy"); got != "default-src 'none'; sandbox" {
		t.Errorf("PNG CSP = %q, want default-src 'none'; sandbox", got)
	}
	if !bytes.Equal(recPNG.Body.Bytes(), pngBytes) {
		t.Errorf("PNG body corrupted: got %x", recPNG.Body.Bytes())
	}
}

func TestWriteUploadErrorHandling(t *testing.T) {
	dir := t.TempDir()

	badPath := filepath.Join(dir, "partial.bin")
	if _, err := writeUpload(badPath, &failingReader{}); err == nil {
		t.Fatal("expected writeUpload failure")
	}
	if _, err := os.Stat(badPath); !os.IsNotExist(err) {
		t.Fatalf("partial upload remained after writeUpload error: %v", err)
	}
}

func TestAggregateHeartsDeduplicatesToggleSequences(t *testing.T) {
	updates := []rpc.PostMetadataStatus{
		{Attributes: map[string]string{rpc.RMPSHeart: rpc.RMPSHeartNo, rpc.RMPStatusFrom: "u1", rpc.RMPFromNick: "alice"}},
		{Attributes: map[string]string{rpc.RMPSHeart: rpc.RMPSHeartYes, rpc.RMPStatusFrom: "u1", rpc.RMPFromNick: "alice"}},
		{Attributes: map[string]string{rpc.RMPSHeart: rpc.RMPSHeartYes, rpc.RMPStatusFrom: "u1", rpc.RMPFromNick: "alice"}},
		{Attributes: map[string]string{rpc.RMPSHeart: rpc.RMPSHeartYes, rpc.RMPStatusFrom: "u2", rpc.RMPFromNick: "bob"}},
		{Attributes: map[string]string{rpc.RMPSHeart: rpc.RMPSHeartYes, rpc.RMPStatusFrom: "u2", rpc.RMPFromNick: "bob"}},
		{Attributes: map[string]string{rpc.RMPSHeart: rpc.RMPSHeartNo, rpc.RMPStatusFrom: "u2", rpc.RMPFromNick: "bob"}},
	}
	count, byMe, by := aggregateHearts(updates, "u1")
	if count != 1 || !byMe || len(by) != 1 || by[0].User != "u1" {
		t.Fatalf("aggregateHearts = (%d, %v, %+v), want (1, true, [u1])", count, byMe, by)
	}
}

func TestKrakenDCRUSDDoesNotBlockConcurrentCallers(t *testing.T) {
	s := &StatusServer{}
	s.krakenRate.dcrUSD = 12.5

	started := make(chan struct{})
	release := make(chan struct{})
	rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
		close(started)
		<-release
		body := `{"error":[],"result":{"DCRUSD":{"c":["15.0","1.0"]}}}`
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
	})
	httpc := &http.Client{Transport: rt}

	done1 := make(chan float64, 1)
	go func() {
		done1 <- s.krakenDCRUSD(context.Background(), httpc)
	}()
	<-started

	// Second caller must return the cached 12.5 immediately while request 1 is blocked.
	start := time.Now()
	got2 := s.krakenDCRUSD(context.Background(), httpc)
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("second caller blocked for %v", time.Since(start))
	}
	if got2 != 12.5 {
		t.Fatalf("concurrent caller got %v, want cached 12.5", got2)
	}

	close(release)
	if got1 := <-done1; got1 != 15.0 {
		t.Fatalf("first caller got %v, want 15.0", got1)
	}
}

func TestKrakenDCRUSDThrottlesAfterCancelledFetch(t *testing.T) {
	s := &StatusServer{}
	var calls atomic.Int32
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, r.Context().Err()
	})
	httpc := &http.Client{Transport: rt}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.krakenDCRUSD(ctx, httpc)
	s.krakenDCRUSD(context.Background(), httpc)
	if n := calls.Load(); n != 1 {
		t.Fatalf("Kraken requests = %d, want 1 within the interval", n)
	}
}

func TestRateStateIsolatedPerStatusServer(t *testing.T) {
	s1 := &StatusServer{}
	s2 := &StatusServer{}
	s1.rateState.dcrUSD = 25.5
	s1.rateState.source = "kraken"
	s2.SetRatesSwitch(newRatesSwitch(context.Background(), func(context.Context) {}, s2.ClearRatesCache))

	rec := httptest.NewRecorder()
	s2.handleRates(rec, httptest.NewRequest(http.MethodGet, "/rates", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("s2 status = %d, want 200", rec.Code)
	}
	if s1.rateState.dcrUSD != 25.5 || s1.rateState.source != "kraken" {
		t.Fatalf("s2 zeroed s1 rateState: dcrUSD=%v source=%q", s1.rateState.dcrUSD, s1.rateState.source)
	}
}

func TestIndexMsgLogsAndUnreadCache(t *testing.T) {
	dir := t.TempDir()
	var uid1, uid2, gcid zkidentity.ShortID
	uid1[0] = 0xaa
	uid2[0] = 0xbb
	gcid[0] = 0xcc

	for _, name := range []string{
		"alice." + uid1.String() + ".log",
		"bob_old." + uid2.String() + ".log",
		"bob_new." + uid2.String() + ".log",
		"groupchat.dev." + gcid.String() + ".log",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	pmLogs, gcLogs, ok := indexMsgLogs(dir)
	if !ok {
		t.Fatal("indexMsgLogs failed")
	}
	if st, exists := pmLogs[uid1.String()]; !exists || st.ambiguous {
		t.Fatalf("uid1 log stat = %+v (exists=%v)", st, exists)
	}
	if st, exists := pmLogs[uid2.String()]; !exists || !st.ambiguous {
		t.Fatalf("uid2 expected ambiguous=true, got %+v", st)
	}
	if st, exists := gcLogs[gcid.String()]; !exists || st.ambiguous {
		t.Fatalf("gcid log stat = %+v (exists=%v)", st, exists)
	}

	s := &StatusServer{}
	ref := chatRef{id: uid1}
	st := pmLogs[uid1.String()]
	s.storeUnreadCache(ref, st, 100, "me", 999, 3)
	if n, hit := s.lookupUnreadCache(ref, st, 100, "me", 999); !hit || n != 3 {
		t.Fatalf("cache hit = (%d, %v), want (3, true)", n, hit)
	}
	// Changing any key component (size, lastRead, filterHash, nick) misses cleanly.
	if _, hit := s.lookupUnreadCache(ref, msgLogStat{name: st.name, size: st.size + 10, modNano: st.modNano}, 100, "me", 999); hit {
		t.Error("cache should miss when log size changes")
	}
	if _, hit := s.lookupUnreadCache(ref, st, 101, "me", 999); hit {
		t.Error("cache should miss when lastRead changes")
	}
	if _, hit := s.lookupUnreadCache(ref, st, 100, "me", 1000); hit {
		t.Error("cache should miss when filterHash changes")
	}
}

func TestStatusServerShutdownUnblocksStreamingHandlersQuickly(t *testing.T) {
	certDir := t.TempDir()
	tr := certgen.PathsIn(certDir)
	if _, err := tr.Renew([]string{"127.0.0.1", "localhost"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Reserve an ephemeral free loopback port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	ctrl := &storeController{
		prov:   &switchableProvider{},
		remote: newRemoteProvider(slog.Disabled, nil, time.Second),
	}
	srv := &StatusServer{
		Log:       slog.Disabled,
		Certs:     tr,
		Listen:    addr,
		Notifs:    newNotifBus(slog.Disabled),
		RestartCh: make(chan struct{}),
	}
	srv.SetStoreController(ctrl)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- srv.Run(ctx)
	}()

	// Build an mTLS client using the generated triplet.
	clientCert, err := tls.LoadX509KeyPair(tr.ClientCertPath, tr.ClientKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(tr.CACertPath)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	httpc := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				Certificates: []tls.Certificate{clientCert},
				RootCAs:      pool,
				MinVersion:   tls.VersionTLS12,
			},
		},
	}

	// Poll until /notifications stream opens (200 OK).
	var notifResp *http.Response
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := httpc.Get("https://" + addr + "/notifications")
		if err == nil {
			notifResp = resp
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if notifResp == nil || notifResp.StatusCode != http.StatusOK {
		t.Fatalf("could not open /notifications stream: resp=%v", notifResp)
	}
	defer notifResp.Body.Close()

	resResp, err := httpc.Get("https://" + addr + "/resources/requests")
	if err != nil || resResp.StatusCode != http.StatusOK {
		t.Fatalf("could not open /resources/requests stream: resp=%v err=%v", resResp, err)
	}
	defer resResp.Body.Close()

	start := time.Now()
	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("StatusServer.Run stalled shutting down active streaming handlers")
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("shutdown took %v, want < 1.5s", elapsed)
	}
	// Streams must close cleanly once server stops.
	_, _ = io.ReadAll(notifResp.Body)
	_, _ = io.ReadAll(resResp.Body)
}
