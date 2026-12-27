// Package transport defines the protected GetAudio transport shared by callers.
package transport

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
)

// Load requires operator-provided certificates. It never generates credentials
// or falls back to plaintext/system roots. Reload by restarting the process.
func Load(caFile, certFile, keyFile string) (*tls.Config, error) {
	if caFile == "" || certFile == "" || keyFile == "" {
		return nil, errors.New("audio CA, certificate and private key are required")
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid audio CA bundle")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ClientCAs: roots,
		Certificates: []tls.Certificate{cert}}, nil
}

func Server(c *tls.Config) (*tls.Config, error) {
	if c == nil || c.ClientCAs == nil || len(c.Certificates) == 0 {
		return nil, errors.New("audio mTLS server credentials required")
	}
	v := c.Clone()
	v.MinVersion = tls.VersionTLS13
	v.ClientAuth = tls.RequireAndVerifyClientCert
	return v, nil
}

func Client(c *tls.Config, serverName string) (*tls.Config, error) {
	if c == nil || c.RootCAs == nil || len(c.Certificates) == 0 || serverName == "" || c.InsecureSkipVerify {
		return nil, errors.New("audio mTLS client credentials and server name required")
	}
	v := c.Clone()
	v.MinVersion = tls.VersionTLS13
	v.ServerName = serverName
	return v, nil
}
