// Package audiotest is a local integration harness, never runtime wiring. It
// exercises the real HTTP router, upload services and gRPC authorization server
// with controlled repositories/storage instead of live infrastructure.
package audiotest

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"audio-ingest-service/internal/application"
	"audio-ingest-service/internal/domain"
	"audio-ingest-service/internal/infrastructure/storage"
	"audio-ingest-service/internal/infrastructure/workspace"
	"audio-ingest-service/internal/presentation"
	"audio-ingest-service/internal/presentation/grpcserver"
	"audio-ingest-service/internal/presentation/handler"
	pb "github.com/DictAI/Microservices/contracts/audio"
	"github.com/DictAI/Microservices/contracts/audio/transport"
	"github.com/DictAI/Microservices/contracts/audio/transport/testcerts"
	"github.com/google/uuid"
)

const Secret = "local-fixture-user-signing-key-not-runtime"

type Grants struct {
	sync.Mutex
	Records map[string]application.AudioGrant
	Err     error
}

func (r *Grants) Register(_ context.Context, g application.AudioGrant) error {
	r.Lock()
	defer r.Unlock()
	if r.Err != nil {
		return r.Err
	}
	if _, ok := r.Records[g.AudioID]; ok {
		return errors.New("duplicate source")
	}
	r.Records[g.AudioID] = g
	return nil
}
func (r *Grants) Lookup(_ context.Context, id string) (*application.AudioGrant, error) {
	r.Lock()
	defer r.Unlock()
	if r.Err != nil {
		return nil, r.Err
	}
	g, ok := r.Records[id]
	if !ok {
		return nil, nil
	}
	g.Callers = append([]string(nil), g.Callers...)
	return &g, nil
}
func (r *Grants) RevokeKey(_ context.Context, key string) error {
	r.Lock()
	defer r.Unlock()
	if r.Err != nil {
		return r.Err
	}
	for id, g := range r.Records {
		if g.ObjectKey == key {
			g.Revoked = true
			r.Records[id] = g
		}
	}
	return nil
}
func (r *Grants) SetError(err error) { r.Lock(); defer r.Unlock(); r.Err = err }
func (r *Grants) Count() int         { r.Lock(); defer r.Unlock(); return len(r.Records) }

type Sessions struct {
	domain.AnonymousSessionRepository
	sync.Mutex
	Records map[string]domain.AnonymousSession
	Err     error
}

func (s *Sessions) Create(_ context.Context, v *domain.AnonymousSession) error {
	s.Lock()
	defer s.Unlock()
	if s.Err != nil {
		return s.Err
	}
	v.SessionID = uuid.NewString()
	v.CreatedAt = time.Now()
	v.ExpiresAt = time.Now().Add(7 * 24 * time.Hour)
	v.Status = domain.SessionStatusProcessing
	s.Records[v.AudioID] = *v
	return nil
}
func (s *Sessions) GetByAudioID(_ context.Context, id string) (*domain.AnonymousSession, error) {
	s.Lock()
	defer s.Unlock()
	if s.Err != nil {
		return nil, s.Err
	}
	v, ok := s.Records[id]
	if !ok {
		return nil, nil
	}
	return &v, nil
}
func (s *Sessions) Set(id, owner, status string, expiry time.Time) {
	s.Lock()
	defer s.Unlock()
	v := s.Records[id]
	v.AudioID = id
	v.OwnerUserID = owner
	v.Status = domain.SessionStatus(status)
	v.ExpiresAt = expiry
	s.Records[id] = v
}
func (s *Sessions) Remove(id string)   { s.Lock(); defer s.Unlock(); delete(s.Records, id) }
func (s *Sessions) SetError(err error) { s.Lock(); defer s.Unlock(); s.Err = err }

type Access struct {
	sync.Mutex
	Allowed bool
	Err     error
	policy  application.WorkspaceAccessChecker
}

func (a *Access) CanUpload(ctx context.Context, workspaceID, owner string) (bool, error) {
	a.Lock()
	policy, allowed, err := a.policy, a.Allowed, a.Err
	a.Unlock()
	if policy != nil {
		return policy.CanUpload(ctx, workspaceID, owner)
	}
	return allowed, err
}
func (a *Access) UsePolicy(endpoint string, client *http.Client) {
	a.Lock()
	defer a.Unlock()
	a.policy = workspace.NewHTTPAccessChecker(endpoint, client)
}
func (a *Access) Set(allowed bool, err error) {
	a.Lock()
	defer a.Unlock()
	a.Allowed = allowed
	a.Err = err
}

type Store struct {
	sync.Mutex
	Dir                        string
	Gets, Puts, Closed, Active int
	GetError                   error
	Open                       func(string) (io.ReadCloser, error)
}

func (s *Store) Put(_ context.Context, key string, r io.Reader) error {
	s.Lock()
	s.Puts++
	s.Unlock()
	path := filepath.Join(s.Dir, key)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}
func (s *Store) Get(_ context.Context, key string) (io.ReadCloser, error) {
	s.Lock()
	s.Gets++
	err := s.GetError
	open := s.Open
	s.Unlock()
	if err != nil {
		return nil, err
	}
	var r io.ReadCloser
	if open != nil {
		r, err = open(key)
	} else {
		r, err = os.Open(filepath.Join(s.Dir, key))
	}
	if err != nil {
		return nil, err
	}
	s.Lock()
	s.Active++
	s.Unlock()
	return &trackedReader{ReadCloser: r, done: func() { s.Lock(); s.Active--; s.Closed++; s.Unlock() }}, nil
}
func (s *Store) Delete(_ context.Context, key string) error {
	return os.Remove(filepath.Join(s.Dir, key))
}
func (s *Store) Counts() (gets, puts, closed, active int) {
	s.Lock()
	defer s.Unlock()
	return s.Gets, s.Puts, s.Closed, s.Active
}
func (s *Store) SetOpen(fn func(string) (io.ReadCloser, error)) {
	s.Lock()
	defer s.Unlock()
	s.Open = fn
}
func (s *Store) SetError(err error) { s.Lock(); defer s.Unlock(); s.GetError = err }

type trackedReader struct {
	io.ReadCloser
	once sync.Once
	done func()
}

func (r *trackedReader) Close() error {
	var err error
	r.once.Do(func() { err = r.ReadCloser.Close(); r.done() })
	return err
}

type uploadEvent struct{ AudioID, UploaderUserID, WorkspaceID string }

type Events struct {
	sync.Mutex
	Count int
	Err   error
	last  uploadEvent
}

func (p *Events) WorkspaceID() string { p.Lock(); defer p.Unlock(); return p.last.WorkspaceID }

type Fixture struct {
	Endpoint string
	PKI      *testcerts.PKI
	HTTP     *httptest.Server
	Store    *Store
	Storage  *storage.DelegatedStorage
	Grants   *Grants
	Sessions *Sessions
	Access   *Access
	Events   *Events
}

// uploads is a controlled V2 repository for source authorization tests. Durable
// transactions and real request envelopes are tested separately in db/upload_v2_test.go.
type uploads struct {
	application.V2UploadRepository
	fixture *Fixture
}

func (r *uploads) Submit(ctx context.Context, in application.V2UploadInput) (application.V2UploadResult, error) {
	f := r.fixture
	out := application.V2UploadResult{AudioID: uuid.NewString(), JobID: uuid.NewString(), Version: "source-fixture-v2"}
	key := in.WorkspaceID + "/" + out.AudioID + ".mp3"
	if in.Anonymous {
		key = "anonymous/" + out.AudioID + ".mp3"
		session := &domain.AnonymousSession{AudioID: out.AudioID, OwnerUserID: in.OwnerID}
		if err := f.Sessions.Create(ctx, session); err != nil {
			return out, err
		}
		out.SessionID = &session.SessionID
	}
	if err := f.Storage.Put(ctx, key, in.File); err != nil {
		return out, err
	}
	if err := f.Grants.Register(ctx, application.AudioGrant{AudioID: out.AudioID, OwnerID: in.OwnerID, WorkspaceID: in.WorkspaceID, ObjectKey: key, Callers: []string{testcerts.Worker}}); err != nil {
		return out, err
	}
	f.Events.Lock()
	f.Events.Count++
	f.Events.last = uploadEvent{AudioID: out.AudioID, UploaderUserID: in.OwnerID, WorkspaceID: in.WorkspaceID}
	f.Events.Unlock()
	out.StatusURL = "/meetings/results/" + out.AudioID + "/speech-status"
	return out, nil
}

func New(t testing.TB) *Fixture {
	t.Setenv("AUDIO_UPLOAD_SCRATCH_DIR", t.TempDir())
	t.Helper()
	f := &Fixture{PKI: testcerts.New(t), Store: &Store{Dir: t.TempDir()}, Grants: &Grants{Records: map[string]application.AudioGrant{}}, Sessions: &Sessions{Records: map[string]domain.AnonymousSession{}}, Access: &Access{Allowed: true}, Events: &Events{}}
	f.Storage = &storage.DelegatedStorage{Storage: f.Store, Grants: f.Grants}
	upload := &application.V2UploadService{Repository: &uploads{fixture: f}, Access: f.Access}
	router := presentation.NewRouter(Secret, slog.Default(), &handler.V2UploadHandler{Service: upload, AccountActive: func(context.Context, string) (bool, error) { return true, nil }})
	f.HTTP = httptest.NewUnstartedServer(router)
	f.HTTP.TLS = f.PKI.Server.Clone()
	f.HTTP.StartTLS()
	t.Cleanup(f.HTTP.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverTLS, err := transport.Server(f.PKI.Server)
	if err != nil {
		t.Fatal(err)
	}
	server := grpcserver.NewTransportServer(serverTLS)
	pb.RegisterAudioIngestServiceServer(server, grpcserver.NewAudioIngestServiceServer(f.Storage, f.Access, f.Sessions, f.Grants))
	go func() { _ = server.Serve(listener) }()
	f.Endpoint = listener.Addr().String()
	t.Cleanup(func() { server.Stop(); listener.Close() })
	return f
}
func (f *Fixture) ClientTLS(t testing.TB, identity string) *tls.Config {
	return f.PKI.Client(t, identity)
}
