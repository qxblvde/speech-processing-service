package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/DictAI/Microservices/contracts/audio/transport/testcerts"
	"github.com/jackc/pgx/v5"
)

// A bounded local PostgreSQL SSL-negotiation fixture, not a real database.
// No SQL/authentication result is accepted: after verified startup it sends a
// distinctive fatal error. This proves the real pgx handshake rejects unsafe
// transports before startup/credentials, without claiming DDL/live integration.
func TestAuthorizationDatabaseHandshake(t *testing.T) {
	for _, mode := range []string{"verified", "plaintext-server", "unknown-ca", "wrong-name"} {
		t.Run(mode, func(t *testing.T) {
			pki := testcerts.New(t)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			startup := make(chan bool, 1)
			go func() {
				seen := false
				defer func() { startup <- seen }()
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
				request := make([]byte, 8)
				if _, err = io.ReadFull(conn, request); err != nil || binary.BigEndian.Uint32(request[4:]) != 80877103 {
					return
				}
				if mode == "plaintext-server" {
					_, _ = conn.Write([]byte{'N'})
					return
				}
				if _, err = conn.Write([]byte{'S'}); err != nil {
					return
				}
				secure := tls.Server(conn, pki.Server.Clone())
				if err = secure.Handshake(); err != nil {
					return
				}
				length := make([]byte, 4)
				if _, err = io.ReadFull(secure, length); err != nil {
					return
				}
				n := binary.BigEndian.Uint32(length)
				if n < 8 || n > 65536 {
					return
				}
				if _, err = io.CopyN(io.Discard, secure, int64(n-4)); err != nil {
					return
				}
				seen = true
				body := []byte("SFATAL\x00C28000\x00Mfixture-stop\x00\x00")
				response := make([]byte, 5)
				response[0] = 'E'
				binary.BigEndian.PutUint32(response[1:], uint32(len(body)+4))
				_, _ = secure.Write(append(response, body...))
			}()
			cfg, err := verifiedDatabaseConfig("postgres://owner:fixture@audio.test/auth?sslmode=verify-full")
			if err != nil {
				t.Fatal(err)
			}
			cfg.LookupFunc = func(context.Context, string) ([]string, error) { return []string{"127.0.0.1"}, nil }
			cfg.DialFunc = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, listener.Addr().String())
			}
			if mode != "unknown-ca" {
				cfg.TLSConfig.RootCAs = pki.Roots
			}
			if mode == "wrong-name" {
				cfg.TLSConfig.ServerName = "wrong.invalid"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			conn, err := pgx.ConnectConfig(ctx, cfg)
			if conn != nil {
				_ = conn.Close(ctx)
			}
			if err == nil {
				t.Fatal("fixture unexpectedly authenticated a database")
			}
			select {
			case seen := <-startup:
				if seen != (mode == "verified") {
					t.Fatalf("database startup crossed unverified transport: %v", seen)
				}
				if mode == "verified" && !strings.Contains(err.Error(), "fixture-stop") {
					t.Fatalf("verified handshake did not reach fixture: %v", err)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("database fixture leaked")
			}
		})
	}
}
