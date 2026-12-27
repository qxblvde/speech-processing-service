package securetransport

import (
	"errors"
	"net/url"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

// Connect requires all NATS URLs to use TLS and supplies separate service keys.
// Invalid active credentials close the connection; the operator renews/restarts
// a failed process, never downgrades transport. No user JWT is a broker credential.
func Connect(raw string) (*nats.Conn, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "tls" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("one credential-free TLS NATS endpoint required")
	}
	files := Files{os.Getenv("NATS_TLS_CA"), os.Getenv("NATS_TLS_CERT"), os.Getenv("NATS_TLS_KEY"), os.Getenv("NATS_TLS_REVOKED")}
	name := os.Getenv("NATS_TLS_SERVER_NAME")
	if name == "" || name != u.Hostname() {
		return nil, errors.New("NATS TLS hostname must match configured name")
	}
	cfg, err := files.Config(false, name)
	if err != nil {
		return nil, err
	}
	nc, err := nats.Connect(raw, nats.Secure(cfg), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second), nats.Timeout(3*time.Second))
	if err != nil {
		return nil, errors.New("protected NATS connection failed")
	}
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			if nc.IsClosed() {
				return
			}
			state, e := nc.TLSConnectionState()
			if e != nil || files.Check(state, true, name) != nil {
				nc.Close()
				return
			}
		}
	}()
	return nc, nil
}
