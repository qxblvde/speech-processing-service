// Package securetransport loads operator credentials without plaintext fallback.
package securetransport

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"time"
)

type Files struct{ CA, Cert, Key, Revoked string }

func (f Files) load() (*tls.Config, error) {
	if f.CA == "" || f.Cert == "" || f.Key == "" || f.Revoked == "" {
		return nil, errors.New("operator TLS files and revocation list required")
	}
	ca, err := os.ReadFile(f.CA)
	if err != nil {
		return nil, errors.New("TLS CA unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("TLS CA invalid")
	}
	pair, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, errors.New("TLS keypair unavailable")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) || leaf.NotAfter.Sub(leaf.NotBefore) > 24*time.Hour {
		return nil, errors.New("valid <=24h leaf certificate required")
	}
	if err = f.notRevoked([]*x509.Certificate{leaf}); err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ClientCAs: roots, Certificates: []tls.Certificate{pair}}, nil
}
func (f Files) notRevoked(chain []*x509.Certificate) error {
	data, err := os.ReadFile(f.Revoked)
	if err != nil {
		return errors.New("certificate revocation state unavailable")
	}
	var ids []string
	if err = json.Unmarshal(data, &ids); err != nil || ids == nil {
		return errors.New("certificate revocation state invalid")
	}
	revoked := map[string]bool{}
	for _, id := range ids {
		b, e := hex.DecodeString(id)
		if e != nil || len(b) != 32 {
			return errors.New("invalid revocation fingerprint")
		}
		revoked[id] = true
	}
	for _, cert := range chain {
		fp := sha256.Sum256(cert.Raw)
		if revoked[hex.EncodeToString(fp[:])] {
			return errors.New("certificate revoked")
		}
	}
	return nil
}

// Check revalidates established peers against current roots, time and denylist.
func (f Files) Check(state tls.ConnectionState, serverPeer bool, name string) error {
	cfg, err := f.load()
	if err != nil {
		return err
	}
	if len(state.PeerCertificates) == 0 {
		return errors.New("TLS peer required")
	}
	if err = f.notRevoked(state.PeerCertificates); err != nil {
		return err
	}
	leaf := state.PeerCertificates[0]
	if leaf.NotAfter.Sub(leaf.NotBefore) > 24*time.Hour {
		return errors.New("peer certificate lifetime exceeds policy")
	}
	intermediates := x509.NewCertPool()
	for _, c := range state.PeerCertificates[1:] {
		intermediates.AddCert(c)
	}
	usage := x509.ExtKeyUsageClientAuth
	if serverPeer {
		usage = x509.ExtKeyUsageServerAuth
	}
	_, err = leaf.Verify(x509.VerifyOptions{Roots: cfg.RootCAs, Intermediates: intermediates, DNSName: name, KeyUsages: []x509.ExtKeyUsage{usage}})
	return err
}

// Config reloads leaves on each handshake and server trust bundles on each new
// connection. Client CA rotation uses an operator dual-trust bundle plus restart;
// active peers are always checked against the current bundle, fail closed.
func (f Files) Config(server bool, name string) (*tls.Config, error) {
	cfg, err := f.load()
	if err != nil {
		return nil, err
	}
	if server {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
			fresh, e := f.load()
			if e != nil {
				return nil, e
			}
			fresh.ClientAuth = tls.RequireAndVerifyClientCert
			fresh.VerifyConnection = func(s tls.ConnectionState) error { return f.Check(s, false, "") }
			return fresh, nil
		}
	} else {
		if name == "" {
			return nil, errors.New("TLS server name required")
		}
		cfg.ServerName = name
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			fresh, e := f.load()
			if e != nil {
				return nil, e
			}
			return &fresh.Certificates[0], nil
		}
		cfg.VerifyConnection = func(s tls.ConnectionState) error { return f.Check(s, true, name) }
	}
	return cfg, nil
}
