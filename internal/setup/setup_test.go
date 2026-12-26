// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package setup

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/companyzero/bisonrelay/zkidentity"
	"github.com/decred/slog"

	"github.com/karamble/brclientd/internal/certgen"
)

func TestConcurrentRestoreRequestsSerializedWithoutCorruption(t *testing.T) {
	appDir := t.TempDir()
	restored := make(chan struct{}, 1)
	srv := &Server{
		Log:        slog.Disabled,
		AppDataDir: appDir,
	}
	handler := srv.handleRestore(restored)

	payloadA := bytes.Repeat([]byte("A"), 64*1024)
	payloadB := bytes.Repeat([]byte("B"), 64*1024)

	var (
		wg        sync.WaitGroup
		succeeded atomic.Int32
		conflicts atomic.Int32
	)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		body := payloadA
		if i%2 == 1 {
			body = payloadB
		}
		go func(b []byte) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/restore-backup", bytes.NewReader(b))
			rec := httptest.NewRecorder()
			handler(rec, req)
			switch rec.Code {
			case http.StatusNoContent:
				succeeded.Add(1)
			case http.StatusConflict:
				conflicts.Add(1)
			default:
				t.Errorf("unexpected status %d: %s", rec.Code, rec.Body.String())
			}
		}(body)
	}
	wg.Wait()

	if succeeded.Load() != 1 || conflicts.Load() != 7 {
		t.Fatalf("succeeded=%d conflicts=%d, want 1 and 7", succeeded.Load(), conflicts.Load())
	}
	got, err := os.ReadFile(StagingPath(appDir))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payloadA) && !bytes.Equal(got, payloadB) {
		t.Fatalf("staged restore file was corrupted (len=%d)", len(got))
	}
}

func TestCreateIdentityAndRestoreMutuallyExclusive(t *testing.T) {
	appDir := t.TempDir()
	idCh := make(chan *zkidentity.FullIdentity, 1)
	done := make(chan struct{}, 1)
	restored := make(chan struct{}, 1)
	srv := &Server{
		Log:          slog.Disabled,
		AppDataDir:   appDir,
		IdentityChan: idCh,
	}

	rec1 := httptest.NewRecorder()
	srv.handleCreate(done)(rec1, httptest.NewRequest(http.MethodPost, "/create-identity", bytes.NewBufferString(`{"nick":"alice","name":"Alice"}`)))
	if rec1.Code != http.StatusNoContent {
		t.Fatalf("create status = %d, want 204", rec1.Code)
	}

	rec2 := httptest.NewRecorder()
	srv.handleRestore(restored)(rec2, httptest.NewRequest(http.MethodPost, "/restore-backup", bytes.NewBufferString("tarbytes")))
	if rec2.Code != http.StatusConflict {
		t.Fatalf("restore after create status = %d, want 409", rec2.Code)
	}
	if _, err := os.Stat(StagingPath(appDir)); !os.IsNotExist(err) {
		t.Fatalf("restore staged a file after create already succeeded")
	}
}

func TestCreatedPublicIdentityRetainedAcrossZeroing(t *testing.T) {
	idCh := make(chan *zkidentity.FullIdentity, 1)
	done := make(chan struct{}, 1)
	srv := &Server{
		Log:          slog.Disabled,
		IdentityChan: idCh,
	}
	if srv.CreatedPublicIdentity() != nil {
		t.Fatal("expected nil CreatedPublicIdentity before creation")
	}

	rec := httptest.NewRecorder()
	srv.handleCreate(done)(rec, httptest.NewRequest(http.MethodPost, "/create-identity", bytes.NewBufferString(`{"nick":"alice","name":"Alice Smith"}`)))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}

	// Simulate BR's loadLocalID mutating/zeroing the delivered FullIdentity.
	delivered := <-idCh
	for i := range delivered.PrivateKey {
		delivered.PrivateKey[i] = 0
	}
	for i := range delivered.PrivateSigKey {
		delivered.PrivateSigKey[i] = 0
	}
	delivered.Public.Nick = "mutated"

	pub := srv.CreatedPublicIdentity()
	if pub == nil || pub.Nick != "alice" || pub.Name != "Alice Smith" {
		t.Fatalf("CreatedPublicIdentity() = %+v, want nick=alice name='Alice Smith'", pub)
	}
}

func TestServerRunExitsOnCreateAndRestore(t *testing.T) {
	tr := certgen.PathsIn(t.TempDir())
	if _, err := tr.Renew([]string{"127.0.0.1", "localhost"}, time.Now()); err != nil {
		t.Fatal(err)
	}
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
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				Certificates: []tls.Certificate{clientCert},
				RootCAs:      pool,
				MinVersion:   tls.VersionTLS12,
			},
		},
	}
	defer httpc.CloseIdleConnections()

	freeAddr := func(t *testing.T) string {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		return addr
	}

	postUntilReady := func(t *testing.T, url, body string) *http.Response {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := httpc.Post(url, "application/json", bytes.NewBufferString(body))
			if err == nil {
				return resp
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("server at %s did not become reachable", url)
		return nil
	}

	// Create-identity path.
	addr1 := freeAddr(t)
	idCh := make(chan *zkidentity.FullIdentity, 1)
	srv1 := &Server{
		Log:          slog.Disabled,
		Certs:        tr,
		Listen:       addr1,
		IdentityChan: idCh,
		AppDataDir:   t.TempDir(),
	}
	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	runErr1 := make(chan error, 1)
	go func() { runErr1 <- srv1.Run(ctx1) }()

	resp1 := postUntilReady(t, "https://"+addr1+"/create-identity", `{"nick":"alice","name":"Alice"}`)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusNoContent {
		t.Fatalf("create-identity status = %d, want 204", resp1.StatusCode)
	}
	select {
	case err := <-runErr1:
		if err != nil {
			t.Fatalf("Run after create-identity = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run hung after create-identity")
	}

	// Restore-backup path.
	addr2 := freeAddr(t)
	srv2 := &Server{
		Log:        slog.Disabled,
		Certs:      tr,
		Listen:     addr2,
		AppDataDir: t.TempDir(),
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	runErr2 := make(chan error, 1)
	go func() { runErr2 <- srv2.Run(ctx2) }()

	resp2 := postUntilReady(t, "https://"+addr2+"/restore-backup", "backup-payload")
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("restore-backup status = %d, want 204", resp2.StatusCode)
	}
	select {
	case err := <-runErr2:
		if !errors.Is(err, ErrRestorePending) {
			t.Fatalf("Run after restore-backup = %v, want ErrRestorePending", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run hung after restore-backup")
	}
}

func TestServerRunClosesStalledRequestsOnShutdownTimeout(t *testing.T) {
	tr := certgen.PathsIn(t.TempDir())
	if _, err := tr.Renew([]string{"127.0.0.1", "localhost"}, time.Now()); err != nil {
		t.Fatal(err)
	}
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
	defer httpc.CloseIdleConnections()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	appDir := t.TempDir()
	idCh := make(chan *zkidentity.FullIdentity, 1)
	srv := &Server{
		Log:          slog.Disabled,
		Certs:        tr,
		Listen:       addr,
		IdentityChan: idCh,
		AppDataDir:   appDir,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run(ctx) }()

	// Wait until the pre-setup listener is accepting TLS connections.
	readyDeadline := time.Now().Add(2 * time.Second)
	ready := false
	for time.Now().Before(readyDeadline) {
		resp, err := httpc.Get("https://" + addr + "/create-identity")
		if err == nil {
			_ = resp.Body.Close()
			ready = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !ready {
		t.Fatal("pre-setup server did not become reachable")
	}

	// Hold an open /restore-backup upload streaming via an unclosed pipe.
	pr, pw := io.Pipe()
	defer pw.Close()
	req, err := http.NewRequest(http.MethodPost, "https://"+addr+"/restore-backup", pr)
	if err != nil {
		t.Fatal(err)
	}
	restoreDone := make(chan error, 1)
	go func() {
		resp, err := httpc.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		restoreDone <- err
	}()

	if _, err := pw.Write([]byte("partial-backup-chunk")); err != nil {
		t.Fatalf("pipe write: %v", err)
	}
	// Wait until handleRestore has opened its partial staging file.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		matches, _ := filepath.Glob(filepath.Join(appDir, StagingFileName+".partial-*"))
		if len(matches) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if matches, _ := filepath.Glob(filepath.Join(appDir, StagingFileName+".partial-*")); len(matches) == 0 {
		t.Fatal("stalled /restore-backup never created partial staging file")
	}

	// Commit /create-identity; Run must exit after shutdown grace and forcibly
	// close the stalled upload connection rather than leave it open.
	resp, err := httpc.Post("https://"+addr+"/create-identity", "application/json",
		bytes.NewBufferString(`{"nick":"alice","name":"Alice"}`))
	if err != nil {
		t.Fatalf("create-identity: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("create-identity status = %d, want 204", resp.StatusCode)
	}

	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Run did not return after shutdown grace period")
	}

	// Once Run has returned, the stalled /restore-backup handler must have
	// been unblocked by srv.Close() and removed its partial staging file.
	cleanupDeadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(cleanupDeadline) {
		matches, _ := filepath.Glob(filepath.Join(appDir, StagingFileName+".partial-*"))
		if len(matches) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if matches, _ := filepath.Glob(filepath.Join(appDir, StagingFileName+".partial-*")); len(matches) != 0 {
		t.Fatalf("stalled /restore-backup handler stayed open after Server.Run returned (partial files: %v)", matches)
	}
	_ = pw.Close()
	select {
	case <-restoreDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client restore request did not finish after closing pipe")
	}
}
