package main

import (
	"crypto/tls"
	"testing"
)

func TestAuthorizationDatabaseTLSConfiguration(t *testing.T) {
	for _, name := range []string{"PGSSLMODE", "PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY", "PGSERVICE", "PGHOST", "PGHOSTADDR"} {
		t.Setenv(name, "")
	}
	for _, mode := range []string{"disable", "allow", "prefer", "require", "verify-ca"} {
		t.Run(mode, func(t *testing.T) {
			if _, err := verifiedDatabaseConfig("postgres://owner:secret@db.example.test/auth?sslmode=" + mode); err == nil {
				t.Fatal("unverified/fallback database transport accepted")
			}
		})
	}
	c, err := verifiedDatabaseConfig("postgres://owner:secret@db.example.test/auth?sslmode=verify-full")
	if err != nil {
		t.Fatal(err)
	}
	if c.TLSConfig.InsecureSkipVerify || c.TLSConfig.ServerName != "db.example.test" || c.TLSConfig.MinVersion < tls.VersionTLS12 {
		t.Fatal("database verification lost")
	}
	// Explicit TLS settings override a potentially unsafe process default.
	t.Setenv("PGSSLMODE", "disable")
	if _, err := verifiedDatabaseConfig("postgres://owner:secret@db.example.test/auth?sslmode=verify-full"); err != nil {
		t.Fatal(err)
	}
	if _, err := verifiedDatabaseConfig("host=/tmp dbname=auth sslmode=verify-full"); err == nil {
		t.Fatal("Unix socket bypassed TLS requirement")
	}
}
