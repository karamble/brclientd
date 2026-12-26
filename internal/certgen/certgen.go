// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

// Package certgen produces the mTLS cert triplet brclientd uses for its
// pre-setup endpoint and the clientrpc surface. File naming matches the
// brclient / dcrlnd convention: rpc-ca.cert, rpc-ca.key, rpc.cert, rpc.key,
// rpc-client.cert, rpc-client.key.
package certgen

import (
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// errCAInvalid marks a CA certificate/key pair that is missing, unparseable,
// or mismatched so Renew can replace a broken pair without clobbering a valid
// CA on transient filesystem or permission errors.
var errCAInvalid = errors.New("invalid CA certificate or key")

// Triplet groups the on-disk paths for the CA + server + client cert pairs.
// leafValidity is how long a server or client certificate lasts, as Bison
// Relay's own clientrpc certificates do (bisonrelay internal/tlsconn).
const leafValidity = time.Hour * 24 * 365 * 10

// renewWithin is how close to its end a certificate is issued again.
const renewWithin = time.Hour * 24 * 365

type Triplet struct {
	Dir            string
	CACertPath     string
	CAKeyPath      string
	ServerCertPath string
	ServerKeyPath  string
	ClientCertPath string
	ClientKeyPath  string
}

// PathsIn returns the standard triplet rooted at dir.
func PathsIn(dir string) Triplet {
	return Triplet{
		Dir:            dir,
		CACertPath:     filepath.Join(dir, "rpc-ca.cert"),
		CAKeyPath:      filepath.Join(dir, "rpc-ca.key"),
		ServerCertPath: filepath.Join(dir, "rpc.cert"),
		ServerKeyPath:  filepath.Join(dir, "rpc.key"),
		ClientCertPath: filepath.Join(dir, "rpc-client.cert"),
		ClientKeyPath:  filepath.Join(dir, "rpc-client.key"),
	}
}

// AllPresent reports whether every file in the triplet exists on disk.
func (t Triplet) AllPresent() (bool, error) {
	for _, p := range []string{t.CACertPath, t.CAKeyPath, t.ServerCertPath, t.ServerKeyPath, t.ClientCertPath, t.ClientKeyPath} {
		if _, err := os.Stat(p); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			return false, fmt.Errorf("stat %s: %w", p, err)
		}
	}
	return true, nil
}

// Generate writes a fresh cert triplet to t.Dir. The server cert's Subject
// Alternative Names list is populated from hosts; pass every name (and IP)
// consumers will dial.
func (t Triplet) Generate(hosts []string) error {
	return t.generate(hosts, time.Now())
}

func (t Triplet) generate(hosts []string, now time.Time) error {
	if err := os.MkdirAll(t.Dir, 0o700); err != nil {
		return fmt.Errorf("create cert dir %s: %w", t.Dir, err)
	}

	caPub, caPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return fmt.Errorf("generate CA key: %w", err)
	}
	caSerial, err := randomSerial()
	if err != nil {
		return err
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "brclientd CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, caPub, caPriv)
	if err != nil {
		return fmt.Errorf("create CA cert: %w", err)
	}
	if err := writePEM(t.CACertPath, "CERTIFICATE", caDER, 0o644); err != nil {
		return err
	}
	caKeyDER, err := x509.MarshalPKCS8PrivateKey(caPriv)
	if err != nil {
		return err
	}
	if err := writePEM(t.CAKeyPath, "PRIVATE KEY", caKeyDER, 0o600); err != nil {
		return err
	}

	if err := signLeaf(caTemplate, caPriv, "brclientd", hosts, x509.ExtKeyUsageServerAuth, t.ServerCertPath, t.ServerKeyPath, now); err != nil {
		return fmt.Errorf("server cert: %w", err)
	}
	if err := signLeaf(caTemplate, caPriv, "brclientd-client", nil, x509.ExtKeyUsageClientAuth, t.ClientCertPath, t.ClientKeyPath, now); err != nil {
		return fmt.Errorf("client cert: %w", err)
	}
	return nil
}

// Renew issues again what is close to its end or does not hold, and reports
// what it issued. A CA that is due (or corrupt/mismatched) takes the whole set
// with it; transient I/O or permission errors reading the CA are returned
// without overwriting existing keys. Otherwise a due server or client
// certificate is signed again by the existing CA.
func (t Triplet) Renew(hosts []string, now time.Time) ([]string, error) {
	return t.RenewFor(hosts, hosts, now)
}

// RenewFor is Renew with the hosts a kept server certificate must cover given
// apart from the hosts a new one is issued for.
func (t Triplet) RenewFor(hosts, required []string, now time.Time) ([]string, error) {
	ca, caPriv, err := t.loadCA()
	if err != nil {
		if !errors.Is(err, errCAInvalid) && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("load CA: %w", err)
		}
		if err := t.generate(hosts, now); err != nil {
			return nil, err
		}
		return []string{"ca", "server", "client"}, nil
	}
	if due(ca, now) {
		if err := t.generate(hosts, now); err != nil {
			return nil, err
		}
		return []string{"ca", "server", "client"}, nil
	}
	leaves := []struct {
		name, commonName  string
		hosts, required   []string
		eku               x509.ExtKeyUsage
		certPath, keyPath string
	}{
		{"server", "brclientd", hosts, required, x509.ExtKeyUsageServerAuth, t.ServerCertPath, t.ServerKeyPath},
		{"client", "brclientd-client", nil, nil, x509.ExtKeyUsageClientAuth, t.ClientCertPath, t.ClientKeyPath},
	}
	var renewed []string
	for _, l := range leaves {
		if leafHolds(l.certPath, l.keyPath, ca, l.required, now) {
			continue
		}
		if err := signLeaf(ca, caPriv, l.commonName, l.hosts, l.eku, l.certPath, l.keyPath, now); err != nil {
			return renewed, fmt.Errorf("%s cert: %w", l.name, err)
		}
		renewed = append(renewed, l.name)
	}
	return renewed, nil
}

func due(c *x509.Certificate, now time.Time) bool {
	return c.NotAfter.Sub(now) < renewWithin
}

// loadCA reads the CA certificate and the signing key (Ed25519, ECDSA, or RSA)
// that belongs to it. Format/parse/mismatch failures wrap errCAInvalid; OS
// read failures (such as EACCES/EIO) are returned unwrapped so Renew does not
// overwrite a valid custom CA on transient errors.
func (t Triplet) loadCA() (*x509.Certificate, crypto.Signer, error) {
	ca, err := readCert(t.CACertPath)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := os.ReadFile(t.CAKeyPath)
	if err != nil {
		return nil, nil, err
	}
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, nil, fmt.Errorf("%w: CA key is not PEM", errCAInvalid)
	}
	priv, err := parsePrivateKey(block.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", errCAInvalid, err)
	}
	pubEq, ok := priv.Public().(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !pubEq.Equal(ca.PublicKey) {
		return nil, nil, fmt.Errorf("%w: CA key does not match the CA certificate", errCAInvalid)
	}
	return ca, priv, nil
}

func parsePrivateKey(der []byte) (crypto.Signer, error) {
	if key, err := x509.ParsePKCS8PrivateKey(der); err == nil {
		if signer, ok := key.(crypto.Signer); ok {
			return signer, nil
		}
		return nil, errors.New("unsupported PKCS8 key type")
	}
	if key, err := x509.ParseECPrivateKey(der); err == nil {
		return key, nil
	}
	if key, err := x509.ParsePKCS1PrivateKey(der); err == nil {
		return key, nil
	}
	return nil, errors.New("unsupported or invalid private key")
}

func readCert(path string) (*x509.Certificate, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(b)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("%w: %s holds no certificate", errCAInvalid, path)
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errCAInvalid, err)
	}
	return c, nil
}

// leafHolds reports whether a certificate and its key load, the CA signed it,
// it covers every expected SAN host, and it runs longer than renewWithin.
func leafHolds(certPath, keyPath string, ca *x509.Certificate, hosts []string, now time.Time) bool {
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return false
	}
	c, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || c.CheckSignatureFrom(ca) != nil {
		return false
	}
	for _, h := range hosts {
		if h == "" {
			continue
		}
		if c.VerifyHostname(h) != nil {
			return false
		}
	}
	return !due(c, now)
}

// signLeaf issues a certificate from the CA that lasts leafValidity, but never
// past the CA itself.
func signLeaf(caCert *x509.Certificate, caPriv crypto.Signer, commonName string, hosts []string, eku x509.ExtKeyUsage, certPath, keyPath string, now time.Time) error {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	serial, err := randomSerial()
	if err != nil {
		return err
	}
	notAfter := now.Add(leafValidity)
	if notAfter.After(caCert.NotAfter) {
		notAfter = caCert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, pub, caPriv)
	if err != nil {
		return err
	}
	if err := writePEM(certPath, "CERTIFICATE", der, 0o644); err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return err
	}
	return writePEM(keyPath, "PRIVATE KEY", keyDER, 0o600)
}

// LoadServerTLSConfig returns a *tls.Config configured for an mTLS-protected
// server: presents t.ServerCert{Path,KeyPath} and requires + verifies client
// certs signed by t.CACertPath.
func (t Triplet) LoadServerTLSConfig() (*tls.Config, error) {
	serverCert, err := tls.LoadX509KeyPair(t.ServerCertPath, t.ServerKeyPath)
	if err != nil {
		return nil, fmt.Errorf("load server cert: %w", err)
	}
	caBytes, err := os.ReadFile(t.CACertPath)
	if err != nil {
		return nil, fmt.Errorf("read CA cert: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("failed to parse CA cert")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}, nil
}

func writePEM(path, blockType string, der []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(mode); err != nil {
		cleanup()
		return err
	}
	if err := pem.Encode(tmp, &pem.Block{Type: blockType, Bytes: der}); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func randomSerial() (*big.Int, error) {
	max := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, max)
}
