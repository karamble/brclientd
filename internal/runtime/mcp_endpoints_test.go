// Copyright (c) 2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/karamble/brmcp/bridge"
)

type nopPMSender struct{}

func (nopPMSender) SendPM(context.Context, string, string) error { return nil }

func mcpSettingsCall(t *testing.T, s *StatusServer, method, body string) map[string]json.RawMessage {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handleMCPSettings(rec, httptest.NewRequest(method, "/settings/mcpclient", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", method, rec.Code, rec.Body.String())
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMCPSettingsReplyCarriesTheCertificate(t *testing.T) {
	b, err := bridge.New(bridge.Config{
		DataDir:    t.TempDir(),
		Sender:     nopPMSender{},
		Payer:      bridge.PayerFunc(func(context.Context, string, int64) error { return nil }),
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	s := &StatusServer{}
	s.SetMCPEngine(b)

	if _, ok := mcpSettingsCall(t, s, http.MethodGet, "")["cert"]; ok {
		t.Fatal("certificate reported with TLS off")
	}

	posted := mcpSettingsCall(t, s, http.MethodPost, `{"tls":true,"tls_hosts":["pulse.example"]}`)
	var cert bridge.CertInfo
	if err := json.Unmarshal(posted["cert"], &cert); err != nil {
		t.Fatalf("POST reply cert: %v", err)
	}
	if !strings.Contains(cert.PEM, "BEGIN CERTIFICATE") || cert.Fingerprint == "" {
		t.Fatalf("POST reply cert incomplete: %+v", cert)
	}
	if !strings.Contains(strings.Join(cert.DNSNames, ","), "pulse.example") {
		t.Fatalf("certificate names %v lack pulse.example", cert.DNSNames)
	}
	if strings.Contains(cert.PEM, "PRIVATE KEY") {
		t.Fatal("private key in the reply")
	}

	var got bridge.CertInfo
	if err := json.Unmarshal(mcpSettingsCall(t, s, http.MethodGet, "")["cert"], &got); err != nil {
		t.Fatalf("GET reply cert: %v", err)
	}
	if got.Fingerprint != cert.Fingerprint {
		t.Fatalf("GET fingerprint %s, POST %s", got.Fingerprint, cert.Fingerprint)
	}
}
