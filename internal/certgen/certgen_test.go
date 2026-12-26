// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package certgen

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"os"
	"reflect"
	"testing"
	"time"
)

var hosts = []string{"localhost", "127.0.0.1", "brclientd"}

// setAt writes a fresh triplet as if generated at the given time.
func setAt(t *testing.T, at time.Time) Triplet {
	t.Helper()
	tr := PathsIn(t.TempDir())
	if err := tr.generate(hosts, at); err != nil {
		t.Fatal(err)
	}
	return tr
}

func cert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	c, err := readCert(path)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// shorten signs the set's server and client certificates again so they end
// within days of now.
func shorten(t *testing.T, tr Triplet, now time.Time, days int) {
	t.Helper()
	ca, caPriv, err := tr.loadCA()
	if err != nil {
		t.Fatal(err)
	}
	at := now.Add(-leafValidity).Add(time.Duration(days) * 24 * time.Hour)
	if err := signLeaf(ca, caPriv, "brclientd", hosts, x509.ExtKeyUsageServerAuth, tr.ServerCertPath, tr.ServerKeyPath, at); err != nil {
		t.Fatal(err)
	}
	if err := signLeaf(ca, caPriv, "brclientd-client", nil, x509.ExtKeyUsageClientAuth, tr.ClientCertPath, tr.ClientKeyPath, at); err != nil {
		t.Fatal(err)
	}
}

// verifies checks the leaf chains to the set's CA for its use.
func verifies(t *testing.T, tr Triplet, path string, eku x509.ExtKeyUsage) *x509.Certificate {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(cert(t, tr.CACertPath))
	leaf := cert(t, path)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{eku}}); err != nil {
		t.Fatalf("%s does not verify against the CA: %v", path, err)
	}
	return leaf
}

func TestGenerateGivesLeavesTenYears(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	ca := cert(t, tr.CACertPath)
	for _, p := range []string{tr.ServerCertPath, tr.ClientCertPath} {
		c := cert(t, p)
		if d := c.NotAfter.Sub(now.Add(leafValidity)); d < -time.Second || d > time.Second {
			t.Fatalf("%s ends %v, want %v", p, c.NotAfter, now.Add(leafValidity))
		}
		if c.NotAfter.After(ca.NotAfter) {
			t.Fatalf("%s outlives its CA", p)
		}
	}
	verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
	verifies(t, tr, tr.ClientCertPath, x509.ExtKeyUsageClientAuth)
}

func TestRenewLeavesAFreshSetAlone(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	paths := []string{tr.CACertPath, tr.CAKeyPath, tr.ServerCertPath, tr.ServerKeyPath, tr.ClientCertPath, tr.ClientKeyPath}
	before := map[string][]byte{}
	for _, p := range paths {
		before[p] = read(t, p)
	}
	renewed, err := tr.Renew(hosts, now)
	if err != nil || renewed != nil {
		t.Fatalf("renewed %v, err %v", renewed, err)
	}
	for _, p := range paths {
		if !bytes.Equal(before[p], read(t, p)) {
			t.Fatalf("%s changed", p)
		}
	}
}

func TestRenewSignsDueLeavesWithTheSameCA(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	shorten(t, tr, now, 364) // one day inside the renewal window
	caBefore := read(t, tr.CACertPath)
	caKeyBefore := read(t, tr.CAKeyPath)

	renewed, err := tr.Renew(hosts, now)
	if err != nil || !reflect.DeepEqual(renewed, []string{"server", "client"}) {
		t.Fatalf("renewed %v, err %v", renewed, err)
	}
	if !bytes.Equal(caBefore, read(t, tr.CACertPath)) || !bytes.Equal(caKeyBefore, read(t, tr.CAKeyPath)) {
		t.Fatal("the CA changed")
	}
	ca := cert(t, tr.CACertPath)
	server := verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
	client := verifies(t, tr, tr.ClientCertPath, x509.ExtKeyUsageClientAuth)
	for _, c := range []*x509.Certificate{server, client} {
		if c.NotAfter.Sub(now) < 9*365*24*time.Hour || c.NotAfter.After(ca.NotAfter) {
			t.Fatalf("renewed certificate ends %v, CA ends %v", c.NotAfter, ca.NotAfter)
		}
	}
	if !reflect.DeepEqual(server.DNSNames, []string{"localhost", "brclientd"}) || len(server.IPAddresses) != 1 {
		t.Fatalf("server names %v %v", server.DNSNames, server.IPAddresses)
	}

	if renewed, err := tr.Renew(hosts, now); err != nil || renewed != nil {
		t.Fatalf("a second run renewed %v, err %v", renewed, err)
	}
}

func TestRenewKeepsALeafOutsideTheWindow(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	shorten(t, tr, now, 366)
	if renewed, err := tr.Renew(hosts, now); err != nil || renewed != nil {
		t.Fatalf("renewed %v, err %v", renewed, err)
	}
}

func TestRenewedLeafStopsAtTheCA(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now.AddDate(-8, 0, 0)) // the CA has two years left
	shorten(t, tr, now, 30)
	if _, err := tr.Renew(hosts, now); err != nil {
		t.Fatal(err)
	}
	ca := cert(t, tr.CACertPath)
	if got := cert(t, tr.ServerCertPath).NotAfter; !got.Equal(ca.NotAfter) {
		t.Fatalf("server ends %v, CA ends %v", got, ca.NotAfter)
	}
}

func TestRenewReplacesTheWholeSetWithADueCA(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now.AddDate(-9, -6, 0)) // the CA has half a year left
	caBefore := read(t, tr.CACertPath)
	renewed, err := tr.Renew(hosts, now)
	if err != nil || !reflect.DeepEqual(renewed, []string{"ca", "server", "client"}) {
		t.Fatalf("renewed %v, err %v", renewed, err)
	}
	if bytes.Equal(caBefore, read(t, tr.CACertPath)) {
		t.Fatal("the CA was kept")
	}
	verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
	verifies(t, tr, tr.ClientCertPath, x509.ExtKeyUsageClientAuth)
}

func TestRenewReplacesTheSetWhenTheCAKeyDoesNotHold(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	other := setAt(t, now)
	if err := os.WriteFile(tr.CAKeyPath, read(t, other.CAKeyPath), 0o600); err != nil {
		t.Fatal(err)
	}
	renewed, err := tr.Renew(hosts, now)
	if err != nil || len(renewed) != 3 {
		t.Fatalf("renewed %v, err %v", renewed, err)
	}
	verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
}

func TestRenewSignsALeafThatDoesNotHold(t *testing.T) {
	now := time.Now()
	for name, spoil := range map[string]func(tr, other Triplet) error{
		"unreadable": func(tr, _ Triplet) error { return os.WriteFile(tr.ServerCertPath, []byte("not a certificate"), 0o644) },
		"another CA": func(tr, other Triplet) error {
			if err := os.WriteFile(tr.ServerCertPath, read(t, other.ServerCertPath), 0o644); err != nil {
				return err
			}
			return os.WriteFile(tr.ServerKeyPath, read(t, other.ServerKeyPath), 0o600)
		},
		"key of another certificate": func(tr, _ Triplet) error {
			return os.WriteFile(tr.ServerKeyPath, read(t, tr.ClientKeyPath), 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			tr, other := setAt(t, now), setAt(t, now)
			if err := spoil(tr, other); err != nil {
				t.Fatal(err)
			}
			renewed, err := tr.Renew(hosts, now)
			if err != nil || !reflect.DeepEqual(renewed, []string{"server"}) {
				t.Fatalf("renewed %v, err %v", renewed, err)
			}
			verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
		})
	}
}

func TestRenewPreservesCustomECDSACAAndSignsLeaves(t *testing.T) {
	now := time.Now()
	tr := PathsIn(t.TempDir())

	caPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "custom ECDSA CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caPriv.PublicKey, caPriv)
	if err != nil {
		t.Fatal(err)
	}
	caKeyDER, err := x509.MarshalECPrivateKey(caPriv)
	if err != nil {
		t.Fatal(err)
	}
	if err := writePEM(tr.CACertPath, "CERTIFICATE", caDER, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePEM(tr.CAKeyPath, "EC PRIVATE KEY", caKeyDER, 0o600); err != nil {
		t.Fatal(err)
	}
	// Leaves due for renewal.
	at := now.Add(-leafValidity).Add(10 * 24 * time.Hour)
	if err := signLeaf(caTmpl, caPriv, "brclientd", hosts, x509.ExtKeyUsageServerAuth, tr.ServerCertPath, tr.ServerKeyPath, at); err != nil {
		t.Fatal(err)
	}
	if err := signLeaf(caTmpl, caPriv, "brclientd-client", nil, x509.ExtKeyUsageClientAuth, tr.ClientCertPath, tr.ClientKeyPath, at); err != nil {
		t.Fatal(err)
	}

	caBefore := read(t, tr.CACertPath)
	caKeyBefore := read(t, tr.CAKeyPath)

	renewed, err := tr.Renew(hosts, now)
	if err != nil || !reflect.DeepEqual(renewed, []string{"server", "client"}) {
		t.Fatalf("renewed %v, err %v; want [server client]", renewed, err)
	}
	if !bytes.Equal(caBefore, read(t, tr.CACertPath)) || !bytes.Equal(caKeyBefore, read(t, tr.CAKeyPath)) {
		t.Fatal("custom ECDSA CA was overwritten")
	}
	verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
	verifies(t, tr, tr.ClientCertPath, x509.ExtKeyUsageClientAuth)
}

func TestRenewDoesNotWipeCAOnPermissionError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores chmod 0000")
	}
	now := time.Now()
	tr := setAt(t, now)
	caBefore := read(t, tr.CACertPath)
	if err := os.Chmod(tr.CAKeyPath, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(tr.CAKeyPath, 0o600) })

	if _, err := tr.Renew(hosts, now); err == nil {
		t.Fatal("expected permission error from Renew")
	}
	if !bytes.Equal(caBefore, read(t, tr.CACertPath)) {
		t.Fatal("CA cert was overwritten on permission error")
	}
}

func TestWritePEMEnforcesModeOnOverwrite(t *testing.T) {
	p := PathsIn(t.TempDir()).ServerKeyPath
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePEM(p, "PRIVATE KEY", []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want 0600", fi.Mode().Perm())
	}
}

func TestRenewReissuesServerCertWhenHostsChange(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	caBefore := read(t, tr.CACertPath)
	clientBefore := read(t, tr.ClientCertPath)

	updatedHosts := []string{"localhost", "127.0.0.1", "brclientd", "192.168.1.50", "node.lan"}
	renewed, err := tr.Renew(updatedHosts, now)
	if err != nil || !reflect.DeepEqual(renewed, []string{"server"}) {
		t.Fatalf("renewed = %v, err = %v; want [server]", renewed, err)
	}
	if !bytes.Equal(caBefore, read(t, tr.CACertPath)) {
		t.Fatal("CA cert changed unexpectedly")
	}
	if !bytes.Equal(clientBefore, read(t, tr.ClientCertPath)) {
		t.Fatal("client cert changed unexpectedly")
	}
	server := verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
	for _, h := range updatedHosts {
		if err := server.VerifyHostname(h); err != nil {
			t.Errorf("renewed server cert does not cover %q: %v", h, err)
		}
	}
	if renewed, err := tr.Renew(updatedHosts, now); err != nil || renewed != nil {
		t.Fatalf("second Renew with same hosts renewed %v, err %v", renewed, err)
	}
}

func TestRenewForKeepsServerCertWhenOnlyAutomaticHostsChange(t *testing.T) {
	now := time.Now()
	tr := setAt(t, now)
	serverBefore := read(t, tr.ServerCertPath)

	hosts := []string{"localhost", "127.0.0.1", "another-container-id"}
	if renewed, err := tr.RenewFor(hosts, nil, now); err != nil || renewed != nil {
		t.Fatalf("renewed = %v, err = %v; want nothing", renewed, err)
	}
	if !bytes.Equal(serverBefore, read(t, tr.ServerCertPath)) {
		t.Fatal("server cert changed for an automatic host name")
	}

	hosts = append(hosts, "node.lan")
	renewed, err := tr.RenewFor(hosts, []string{"node.lan"}, now)
	if err != nil || !reflect.DeepEqual(renewed, []string{"server"}) {
		t.Fatalf("renewed = %v, err = %v; want [server]", renewed, err)
	}
	server := verifies(t, tr, tr.ServerCertPath, x509.ExtKeyUsageServerAuth)
	for _, h := range hosts {
		if err := server.VerifyHostname(h); err != nil {
			t.Errorf("renewed server cert does not cover %q: %v", h, err)
		}
	}
}
