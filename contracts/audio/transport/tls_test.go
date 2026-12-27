package transport_test

import (
	"crypto/tls"
	"github.com/DictAI/Microservices/contracts/audio/transport"
	"github.com/DictAI/Microservices/contracts/audio/transport/testcerts"
	"testing"
)

func TestTransportFailClosed(t *testing.T) {
	if _, err := transport.Load("", "", ""); err == nil {
		t.Fatal("missing credentials accepted")
	}
	p := testcerts.New(t)
	s, err := transport.Server(p.Server)
	if err != nil || s.ClientAuth != tls.RequireAndVerifyClientCert || s.MinVersion != tls.VersionTLS13 {
		t.Fatalf("server policy: %v", err)
	}
	c := p.Client(t, testcerts.Worker)
	if _, err := transport.Client(c, ""); err == nil {
		t.Fatal("missing server name accepted")
	}
	c.InsecureSkipVerify = true
	if _, err := transport.Client(c, "audio.test"); err == nil {
		t.Fatal("insecure verification accepted")
	}
}
