package audio

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"audio-ingest-service/audiotest"
	"github.com/DictAI/Microservices/contracts/audio/transport/testcerts"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const fixtureOwner = "11111111-1111-4111-8111-111111111111"

func uploadCredential(t *testing.T, claims jwt.MapClaims) string {
	t.Helper()
	if claims == nil {
		claims = jwt.MapClaims{"user_id": fixtureOwner, "iss": "dictai-auth-v2", "aud": "dictai-user", "exp": time.Now().Add(time.Hour).Unix()}
	}
	s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(audiotest.Secret))
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func fixtureUpload(t *testing.T, f *audiotest.Fixture, workspace, token, claimed string, r io.Reader) (int, application.AudioRequest) {
	t.Helper()
	// Multipart body is streamed too; only the tiny source in short cases fits
	// in memory. The long fixture remains covered by the original memory probe.
	pr, pw := io.Pipe()
	w := multipart.NewWriter(pw)
	done := make(chan error, 1)
	go func() {
		var err error
		if workspace != "" {
			err = w.WriteField("workspace_id", workspace)
		}
		if err == nil {
			var part io.Writer
			part, err = w.CreateFormFile("audio", "fixture.wav")
			if err == nil {
				_, err = io.Copy(part, r)
			}
		}
		if err == nil {
			err = w.Close()
		}
		pw.CloseWithError(err)
		done <- err
	}()
	path := "/ingest/v2/audio/upload/anonymous"
	if workspace != "" {
		path = "/ingest/v2/audio/upload"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", f.HTTP.URL+path, pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", w.FormDataContentType())
	req.Header.Set("Idempotency-Key", "source-fixture-upload")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if claimed != "" {
		req.Header.Set("X-User-Id", claimed)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: f.PKI.Roots, ServerName: "audio.test"}}, Timeout: 60 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	pr.Close()
	<-done
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&result)
	ar := application.AudioRequest{RecordingID: result["audio_id"], OwnerUserID: fixtureOwner}
	if workspace != "" {
		ar.WorkspaceID = &workspace
	}
	return resp.StatusCode, ar
}
func fixtureSource(t *testing.T, f *audiotest.Fixture, identity string) *GRPCSource {
	t.Helper()
	s, err := NewGRPCSourceTLS(f.Endpoint, "audio.test", f.ClientTLS(t, identity))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}
func waitStorageClosed(t *testing.T, f *audiotest.Fixture) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, _, _, active := f.Store.Counts()
		if active == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("storage reader/watcher did not close")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestProtectedPreparationIntegration(t *testing.T) {
	for _, workspace := range []string{"", "be3d1e6c-2ac1-4714-a153-b21909c787bd"} {
		t.Run("workspace="+workspace, func(t *testing.T) {
			f := audiotest.New(t)
			if workspace != "" {
				policy := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path != "/workspaces/"+workspace+"/participants" || req.Header.Get("X-User-ID") != fixtureOwner {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusOK)
				}))
				t.Cleanup(policy.Close)
				f.Access.UsePolicy(policy.URL, policy.Client())
			}
			code, r := fixtureUpload(t, f, workspace, uploadCredential(t, nil), fixtureOwner, newStreamingWAV(2))
			if code != 202 {
				t.Fatalf("upload: %d", code)
			}
			source := fixtureSource(t, f, testcerts.Worker)
			for _, state := range []string{"processing", "ready", "confirmed"} {
				f.Sessions.Set(r.RecordingID, fixtureOwner, state, time.Now().Add(7*24*time.Hour))
				n, temp := completionNormalizer(t, 2)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				prepared, err := (Preparation{Source: source, Normalizer: n}).Prepare(ctx, r)
				cancel()
				if err != nil {
					t.Fatal(err)
				}
				g, err := f.Grants.Lookup(context.Background(), r.RecordingID)
				if err != nil || g == nil {
					t.Fatal(err)
				}
				expected := newStreamingWAV(2)
				expected.pos = expected.length
				expected.closed = true
				verifyPrepared(t, prepared, expected, 2)
				if err := prepared.Close(); err != nil {
					t.Fatal(err)
				}
				if err := prepared.Close(); err != nil {
					t.Fatal(err)
				}
				assertEmptyTemp(t, temp)
				waitStorageClosed(t, f)
			}
		})
	}
}

func TestProtectedWorkspaceTransportDenialsBeforeStorage(t *testing.T) {
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("plaintext policy endpoint reached") }))
	defer plain.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("untrusted TLS policy endpoint reached") }))
	defer secure.Close()
	redirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, plain.URL, http.StatusFound) }))
	defer redirect.Close()
	wrongName := secure.Client()
	wrongName.Transport.(*http.Transport).TLSClientConfig.ServerName = "wrong.invalid"
	for _, tc := range []struct {
		name, endpoint string
		client         *http.Client
	}{
		{"plaintext", plain.URL, plain.Client()},
		{"unknown-ca", secure.URL, nil},
		{"wrong-name", secure.URL, wrongName},
		{"downgrade-redirect", redirect.URL, redirect.Client()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := audiotest.New(t)
			code, req := fixtureUpload(t, f, "be3d1e6c-2ac1-4714-a153-b21909c787bd", uploadCredential(t, nil), "", newStreamingWAV(2))
			if code != 202 {
				t.Fatalf("upload: %d", code)
			}
			f.Access.UsePolicy(tc.endpoint, tc.client)
			n, temp := completionNormalizer(t, 2)
			_, err := (Preparation{Source: fixtureSource(t, f, testcerts.Worker), Normalizer: n}).Prepare(context.Background(), req)
			if err == nil {
				t.Fatal("unverified policy allowed source")
			}
			gets, _, _, active := f.Store.Counts()
			if gets != 0 || active != 0 {
				t.Fatalf("storage read before policy authorization: gets=%d active=%d", gets, active)
			}
			assertEmptyTemp(t, temp)
		})
	}
}

func TestProtectedCanonicalWorkspaceIdentity(t *testing.T) {
	const canonical = "be3d1e6c-2ac1-4714-a153-b21909c787bd"
	for _, input := range []string{strings.ToUpper(canonical), "urn:uuid:" + canonical} {
		t.Run(input, func(t *testing.T) {
			f := audiotest.New(t)
			code, req := fixtureUpload(t, f, input, uploadCredential(t, nil), "", newStreamingWAV(2))
			if code != 202 {
				t.Fatalf("upload: %d", code)
			}
			workspace := f.Events.WorkspaceID()
			if workspace != canonical {
				t.Fatalf("event identity: %q", workspace)
			}
			// Batch takes the resource tuple from the published event. This
			// matches PostgreSQL's UUID::text representation, not raw form input.
			req.WorkspaceID = &workspace
			f.Grants.Lock()
			grant := f.Grants.Records[req.RecordingID]
			f.Grants.Unlock()
			if grant.WorkspaceID != canonical || grant.ObjectKey != canonical+"/"+req.RecordingID+".mp3" {
				t.Fatalf("grant identity: %+v", grant)
			}
			n, temp := completionNormalizer(t, 2)
			p, err := (Preparation{Source: fixtureSource(t, f, testcerts.Worker), Normalizer: n}).Prepare(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			assertEmptyTemp(t, temp)
			waitStorageClosed(t, f)
		})
	}
}

func TestProtectedUploadIdentityAndFailClosed(t *testing.T) {
	for _, name := range []string{"header only", "legacy forged token", "mismatching header", "numeric identity", "missing exp", "expired", "grant repository", "session repository", "workspace deny"} {
		t.Run(name, func(t *testing.T) {
			f := audiotest.New(t)
			token := uploadCredential(t, nil)
			claimed := fixtureOwner
			workspace := ""
			want := 401
			switch name {
			case "header only":
				token = ""
			case "legacy forged token":
				token = uploadCredential(t, jwt.MapClaims{"user_id": fixtureOwner, "exp": time.Now().Add(time.Hour).Unix()})
			case "mismatching header":
				claimed = "victim"
				want = 403
			case "numeric identity":
				token = uploadCredential(t, jwt.MapClaims{"user_id": 42, "iss": "dictai-auth-v2", "aud": "dictai-user", "exp": time.Now().Add(time.Hour).Unix()})
			case "missing exp":
				token = uploadCredential(t, jwt.MapClaims{"user_id": fixtureOwner, "iss": "dictai-auth-v2", "aud": "dictai-user"})
			case "expired":
				token = uploadCredential(t, jwt.MapClaims{"user_id": fixtureOwner, "iss": "dictai-auth-v2", "aud": "dictai-user", "exp": time.Now().Add(-time.Hour).Unix()})
			case "grant repository":
				f.Grants.SetError(errors.New("DB down"))
				want = 503
			case "session repository":
				f.Sessions.SetError(errors.New("DB down"))
				want = 503
			case "workspace deny":
				workspace = "be3d1e6c-2ac1-4714-a153-b21909c787bd"
				f.Access.Set(false, nil)
				want = 403
			}
			code, _ := fixtureUpload(t, f, workspace, token, claimed, newStreamingWAV(1))
			if code != want {
				t.Fatalf("want %d got %d", want, code)
			}
			gets, puts, _, _ := f.Store.Counts()
			if gets != 0 || (want < 500 && puts != 0) || f.Grants.Count() != 0 {
				t.Fatalf("unauthorized storage/grant side effect: gets=%d puts=%d", gets, puts)
			}
		})
	}
}

func TestProtectedSourceAuthorizationDenials(t *testing.T) {
	for _, name := range []string{"wrong owner", "empty owner", "wrong audio", "wrong workspace", "wrong caller", "no grant", "grant repository", "session repository", "missing session", "session owner", "expired", "logical delete", "workspace deny", "workspace error", "storage error"} {
		t.Run(name, func(t *testing.T) {
			f := audiotest.New(t)
			workspace := ""
			if name == "workspace deny" || name == "workspace error" {
				workspace = "be3d1e6c-2ac1-4714-a153-b21909c787bd"
			}
			code, r := fixtureUpload(t, f, workspace, uploadCredential(t, nil), "", newStreamingWAV(1))
			if code != 202 {
				t.Fatal(code)
			}
			identity := testcerts.Worker
			want := codes.PermissionDenied
			switch name {
			case "wrong owner":
				r.OwnerUserID = "victim"
			case "empty owner":
				r.OwnerUserID = ""
			case "wrong audio", "no grant":
				r.RecordingID = "e4c02b64-eb8b-419a-9996-22004894b6f4"
			case "wrong workspace":
				v := "be3d1e6c-2ac1-4714-a153-b21909c787bd"
				r.WorkspaceID = &v
			case "wrong caller":
				identity = "spiffe://dictai.local/service/other"
			case "grant repository":
				f.Grants.SetError(errors.New("DB down"))
				want = codes.Unavailable
			case "session repository":
				f.Sessions.SetError(errors.New("DB down"))
				want = codes.Unavailable
			case "missing session":
				f.Sessions.Remove(r.RecordingID)
			case "session owner":
				f.Sessions.Set(r.RecordingID, "victim", "ready", time.Now().Add(time.Hour))
			case "expired":
				f.Sessions.Set(r.RecordingID, fixtureOwner, "ready", time.Now().Add(-time.Second))
			case "logical delete":
				g, _ := f.Grants.Lookup(context.Background(), r.RecordingID)
				if err := f.Grants.RevokeKey(context.Background(), g.ObjectKey); err != nil {
					t.Fatal(err)
				}
			case "workspace deny":
				f.Access.Set(false, nil)
			case "workspace error":
				f.Access.Set(false, errors.New("workspace down"))
				want = codes.Unavailable
			case "storage error":
				f.Store.SetError(errors.New("storage down"))
				want = codes.NotFound
			}
			s := fixtureSource(t, f, identity)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := s.Open(ctx, r)
			if err == nil {
				t.Fatal("unauthorized source opened")
			}
			if name != "empty owner" && status.Code(err) != want {
				t.Fatalf("want %v got %v", want, err)
			}
			gets, _, _, _ := f.Store.Counts()
			if name != "storage error" && gets != 0 {
				t.Fatal("storage read before deny")
			}
			waitStorageClosed(t, f)
		})
	}
}

type blockedRPCSource struct {
	first                   io.Reader
	blocked, closed, exited chan struct{}
	once, entered           sync.Once
}

func (r *blockedRPCSource) Read(p []byte) (int, error) {
	if r.first != nil {
		n, err := r.first.Read(p)
		if n > 0 {
			return n, nil
		}
		if err != io.EOF {
			return n, err
		}
		r.first = nil
	}
	r.entered.Do(func() { close(r.blocked) })
	<-r.closed
	close(r.exited)
	return 0, os.ErrClosed
}
func (r *blockedRPCSource) Close() error { r.once.Do(func() { close(r.closed) }); return nil }

func TestProtectedPreparationBlockedReadCleanup(t *testing.T) {
	for _, mode := range []string{"cancel", "close", "delete", "repository failure"} {
		t.Run(mode, func(t *testing.T) {
			f := audiotest.New(t)
			code, r := fixtureUpload(t, f, "", uploadCredential(t, nil), "", newStreamingWAV(2))
			if code != 202 {
				t.Fatal(code)
			}
			blocked := &blockedRPCSource{first: bytes.NewReader(make([]byte, 32768)), blocked: make(chan struct{}), closed: make(chan struct{}), exited: make(chan struct{})}
			f.Store.SetOpen(func(string) (io.ReadCloser, error) { return blocked, nil })
			s := fixtureSource(t, f, testcerts.Worker)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := s.Open(ctx, r)
			if err != nil {
				t.Fatal(err)
			}
			n, temp := completionNormalizer(t, 2)
			done := make(chan error, 1)
			go func() { _, err := n.Prepare(ctx, stream); done <- err }()
			select {
			case <-blocked.blocked:
			case <-time.After(3 * time.Second):
				t.Fatal("server did not block")
			}
			started := time.Now()
			switch mode {
			case "cancel":
				cancel()
			case "close":
				stream.Close()
			case "delete":
				g, _ := f.Grants.Lookup(context.Background(), r.RecordingID)
				if err := f.Storage.Delete(context.Background(), g.ObjectKey); err != nil {
					t.Fatal(err)
				}
			case "repository failure":
				f.Grants.SetError(errors.New("DB down"))
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("expected interrupted Prepare")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Prepare/Recv goroutine leaked")
			}
			select {
			case <-blocked.exited:
			case <-time.After(3 * time.Second):
				t.Fatal("server storage reader leaked")
			}
			assertEmptyTemp(t, temp)
			waitStorageClosed(t, f)
			t.Logf("protected blocked-read mode=%s shutdown=%s", mode, time.Since(started))
		})
	}
}

func TestProtectedSourceTLSFailures(t *testing.T) {
	f := audiotest.New(t)
	if _, err := NewGRPCSourceTLS(f.Endpoint, "audio.test", nil); err == nil {
		t.Fatal("missing credentials accepted")
	}
	for _, mode := range []string{"unknown CA", "wrong server name", "no client certificate"} {
		t.Run(mode, func(t *testing.T) {
			c := f.ClientTLS(t, testcerts.Worker)
			serverName := "audio.test"
			switch mode {
			case "unknown CA":
				c.RootCAs = x509.NewCertPool()
			case "wrong server name":
				serverName = "other.test"
			case "no client certificate":
				c.Certificates = nil
			}
			s, err := NewGRPCSourceTLS(f.Endpoint, serverName, c)
			if err != nil {
				return
			}
			defer s.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			_, err = s.Open(ctx, application.AudioRequest{RecordingID: "e4c02b64-eb8b-419a-9996-22004894b6f4", OwnerUserID: fixtureOwner})
			if err == nil {
				t.Fatal("TLS failure opened source")
			}
			gets, _, _, _ := f.Store.Counts()
			if gets != 0 {
				t.Fatal("TLS denial read storage")
			}
		})
	}
}
