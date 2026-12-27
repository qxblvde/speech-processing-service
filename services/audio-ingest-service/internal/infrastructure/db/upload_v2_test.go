package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"audio-ingest-service/internal/application"
	domainerrors "audio-ingest-service/internal/domain/errors"
	"audio-ingest-service/internal/presentation"
	"audio-ingest-service/internal/presentation/handler"
	speech "github.com/DictAI/Microservices/contracts/speech"
	"github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"
)

type uploadStorage struct {
	sync.Mutex
	objects map[string][]byte
	fail    bool
}

func TestV2HTTPAuthorizationStatusOriginalAndRemovedLegacyRoutes(t *testing.T) {
	db := uploadDB(t)
	ctx := context.Background()
	stor := &uploadStorage{objects: map[string][]byte{}}
	repo := &V2Uploads{DB: db, Storage: stor, Access: allowUpload(true), Callers: []string{"spiffe://dictai/service/speech"}, Version: "cpu-v2-1", EngineRevision: "cpu-baseline-1", ConfigRevision: "config-1"}
	svc := &application.V2UploadService{Repository: repo, Access: allowUpload(true)}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := presentation.NewRouter("fixture-secret", log, &handler.V2UploadHandler{DB: db, Service: svc})
	owner := "11111111-1111-4111-8111-111111111111"
	other := "22222222-2222-4222-8222-222222222222"
	token := func(id string) string {
		v, e := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"user_id": id, "iss": "dictai-auth-v2", "aud": "dictai-user", "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte("fixture-secret"))
		if e != nil {
			t.Fatal(e)
		}
		return "Bearer " + v
	}
	upload := func(auth, claimed string) *httptest.ResponseRecorder {
		var b bytes.Buffer
		mw := multipart.NewWriter(&b)
		f, e := mw.CreateFormFile("audio", "not-trusted.mp3")
		if e != nil {
			t.Fatal(e)
		}
		_, _ = f.Write(wav(16000, 16000))
		_ = mw.Close()
		req := httptest.NewRequest("POST", "/ingest/v2/audio/upload/anonymous", &b)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		req.Header.Set("Idempotency-Key", "http-key")
		req.Header.Set("Authorization", auth)
		req.Header.Set("X-User-Id", claimed)
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		return out
	}
	if out := upload("", owner); out.Code != 401 {
		t.Fatal(out.Code, out.Body.String())
	}
	if out := upload(token(owner), other); out.Code != 403 {
		t.Fatal(out.Code, out.Body.String())
	}
	response := upload(token(owner), "")
	if response.Code != 202 {
		t.Fatal(response.Code, response.Body.String())
	}
	var out application.V2UploadResult
	if err := json.Unmarshal(response.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	get := func(path, user string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", token(user))
		result := httptest.NewRecorder()
		router.ServeHTTP(result, req)
		return result
	}
	path := "/ingest/v2/audio/anonymous/" + *out.SessionID
	if result := get(path, other); result.Code != 404 {
		t.Fatal(result.Code, result.Body.String())
	}
	if result := get(path, owner); result.Code != 200 {
		t.Fatal(result.Code, result.Body.String())
	}
	original := "/ingest/v2/audio/" + out.AudioID + "/original"
	if result := get(original, other); result.Code != 404 {
		t.Fatal(result.Code)
	}
	if result := get(original, owner); result.Code != 200 || !bytes.Equal(result.Body.Bytes(), wav(16000, 16000)) {
		t.Fatal(result.Code, result.Body.Len())
	}
	for _, legacy := range []struct{ method, path string }{
		{"POST", "/ingest/audio/upload"},
		{"POST", "/ingest/audio/upload/anonymous"},
		{"POST", "/ingest/audio/anonymous/" + *out.SessionID + "/confirm"},
		{"GET", "/ingest/audio/anonymous/" + *out.SessionID},
		{"GET", "/ingest/audio/anonymous/" + *out.SessionID + "/speakers/1/fragment"},
	} {
		req := httptest.NewRequest(legacy.method, legacy.path, nil)
		req.Header.Set("Authorization", token(owner))
		result := httptest.NewRecorder()
		router.ServeHTTP(result, req)
		if result.Code != 404 {
			t.Fatalf("removed route %s %s: %d %s", legacy.method, legacy.path, result.Code, result.Body.String())
		}
	}
	if _, err := db.Exec(ctx, `UPDATE anonymous_sessions SET expires_at=clock_timestamp()-interval '1 second' WHERE session_id=$1`, out.SessionID); err != nil {
		t.Fatal(err)
	}
	if result := get(original, owner); result.Code != 404 {
		t.Fatal(result.Code)
	}
	if result := get(path, owner); !bytes.Contains(result.Body.Bytes(), []byte(`"status":"expired"`)) {
		t.Fatal(result.Body.String())
	}
}

func (s *uploadStorage) Put(_ context.Context, key string, r io.Reader) error {
	s.Lock()
	defer s.Unlock()
	if s.fail {
		return errors.New("storage offline")
	}
	b, e := io.ReadAll(r)
	s.objects[key] = b
	return e
}
func (s *uploadStorage) Get(_ context.Context, key string) (io.ReadCloser, error) {
	s.Lock()
	defer s.Unlock()
	return io.NopCloser(bytes.NewReader(s.objects[key])), nil
}
func (s *uploadStorage) Delete(_ context.Context, key string) error {
	s.Lock()
	defer s.Unlock()
	delete(s.objects, key)
	return nil
}

type allowUpload bool

func (a allowUpload) CanUpload(context.Context, string, string) (bool, error) { return bool(a), nil }
func uploadDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	t.Setenv("AUDIO_UPLOAD_SCRATCH_DIR", t.TempDir())
	db := testsupport.WorkspaceDatabase(t)
	if _, err := db.Exec(context.Background(), `INSERT INTO users(user_id,email,password_hash,email_verified_at) VALUES('11111111-1111-4111-8111-111111111111','owner@fixture.test','unused',now()),('22222222-2222-4222-8222-222222222222','other@fixture.test','unused',now())`); err != nil {
		t.Fatal(err)
	}
	return db
}
func wav(frames uint32, rate uint32) []byte {
	b := make([]byte, 44+frames*2)
	copy(b, "RIFF")
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)-8))
	copy(b[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(b[16:], 16)
	binary.LittleEndian.PutUint16(b[20:], 1)
	binary.LittleEndian.PutUint16(b[22:], 1)
	binary.LittleEndian.PutUint32(b[24:], rate)
	binary.LittleEndian.PutUint32(b[28:], rate*2)
	binary.LittleEndian.PutUint16(b[32:], 2)
	binary.LittleEndian.PutUint16(b[34:], 16)
	copy(b[36:], "data")
	binary.LittleEndian.PutUint32(b[40:], frames*2)
	return b
}
func TestV2UploadTransactionReplayAndOwnerIsolation(t *testing.T) {
	db := uploadDB(t)
	ctx := context.Background()
	stor := &uploadStorage{objects: map[string][]byte{}}
	repo := &V2Uploads{DB: db, Storage: stor, Callers: []string{"spiffe://dictai/service/speech"}, Version: "cpu-v2-1", EngineRevision: "cpu-baseline-1", ConfigRevision: "config-1"}
	svc := &application.V2UploadService{Repository: repo, Access: allowUpload(true)}
	base := application.V2UploadInput{OwnerID: "11111111-1111-4111-8111-111111111111", Anonymous: true, IdempotencyKey: "same-key"}
	submit := func(in application.V2UploadInput) (application.V2UploadResult, error) {
		in.File = bytes.NewReader(wav(16000, 16000))
		return svc.Upload(ctx, in)
	}
	repo.Fault = func(p string) error {
		if p == "before_commit" {
			return errors.New("crash")
		}
		return nil
	}
	if _, err := submit(base); err == nil {
		t.Fatal("missing crash")
	}
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM speech_jobs`).Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	repo.Fault = func(p string) error {
		if p == "after_commit" {
			return errors.New("lost response")
		}
		return nil
	}
	if _, err := submit(base); err == nil {
		t.Fatal("missing lost response")
	}
	repo.Fault = nil
	got, err := submit(base)
	if err != nil {
		t.Fatal(err)
	}
	again, err := submit(base)
	if err != nil || again.JobID != got.JobID || again.AudioID != got.AudioID {
		t.Fatal(again, err)
	}
	if got.SessionID == nil {
		t.Fatal("session missing")
	}
	var jobs, outbox, grants, sessions int
	if err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM speech_jobs),(SELECT count(*) FROM speech_outbox),(SELECT count(*) FROM audio_read_grants),(SELECT count(*) FROM anonymous_sessions)`).Scan(&jobs, &outbox, &grants, &sessions); err != nil || jobs != 1 || outbox != 1 || grants != 1 || sessions != 1 {
		t.Fatal(jobs, outbox, grants, sessions, err)
	}
	var payload []byte
	if err = db.QueryRow(ctx, `SELECT payload FROM speech_outbox`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Subject string     `json:"subject"`
		EventID string     `json:"event_id"`
		Job     requestJob `json:"job"`
	}
	if err = speech.DecodeStrict(payload, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.EventID != speech.EventID(got.JobID, "request") || envelope.Job.Access.WorkspaceID != nil {
		t.Fatal(string(payload))
	}
	t.Logf("producer request validated: %s", envelope.Subject)
	altered := base
	altered.Language = "en"
	if _, err = submit(altered); !errors.Is(err, application.ErrUploadConflict) {
		t.Fatal(err)
	}
	other := base
	other.OwnerID = "22222222-2222-4222-8222-222222222222"
	if _, err = submit(other); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Session(ctx, *got.SessionID, other.OwnerID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}
	status, err := repo.Session(ctx, *got.SessionID, base.OwnerID)
	if err != nil || status["confirm_required"] != false || status["status"] != "queued" {
		t.Fatal(status, err)
	}
	_, err = db.Exec(ctx, `UPDATE speech_jobs SET state='completed',artifact='{}',preview='{}',finished_at=clock_timestamp() WHERE job_id=$1`, got.JobID)
	if err != nil {
		t.Fatal(err)
	}
	status, err = repo.Session(ctx, *got.SessionID, base.OwnerID)
	if err != nil || status["status"] != "ready" {
		t.Fatal(status, err)
	}
	ordinary := base
	ordinary.Anonymous = false
	ordinary.WorkspaceID = "33333333-3333-4333-8333-333333333333"
	ordinary.IdempotencyKey = "ordinary"
	svc.Access = allowUpload(false)
	if _, err = submit(ordinary); !errors.Is(err, domainerrors.ErrForbidden) {
		t.Fatal(err)
	}
	svc.Access = allowUpload(true)
	result, err := submit(ordinary)
	if err != nil || result.SessionID != nil {
		t.Fatal(result, err)
	}
	var request []byte
	if err = db.QueryRow(ctx, `SELECT request FROM speech_jobs WHERE job_id=$1`, result.JobID).Scan(&request); err != nil {
		t.Fatal(err)
	}
	var j requestJob
	_ = json.Unmarshal(request, &j)
	if j.Access.WorkspaceID == nil || *j.Access.WorkspaceID != ordinary.WorkspaceID {
		t.Fatal(j)
	}
	stor.fail = true
	ordinary.IdempotencyKey = "storage-fails"
	if _, err = submit(ordinary); err == nil {
		t.Fatal("storage failure accepted")
	}
	var count int
	if err = db.QueryRow(ctx, `SELECT count(*) FROM speech_uploads`).Scan(&count); err != nil || count != 3 {
		t.Fatal(count, err)
	}
}
func TestUploadWAVValidation(t *testing.T) {
	good := wav(16000, 16000)
	cases := map[string][]byte{"good": good, "empty": {}, "encoded": []byte("not WAV"), "truncated": good[:len(good)-1]}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "wav")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err = f.Write(b); err != nil {
				t.Fatal(err)
			}
			err = validateUploadWAV(f, int64(len(b)))
			if (name == "good") != (err == nil) {
				t.Fatal(err)
			}
		})
	}
}

func TestUploadWAVCPUBounds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rate     uint32
		channels uint16
		frames   uint32
		valid    bool
	}{
		{"min_rate_channels", 8000, 1, 8000, true},
		{"max_rate_channels", 192000, 8, 192000, true},
		{"below_rate", 7999, 1, 8000, false},
		{"above_rate", 192001, 1, 8000, false},
		{"zero_channels", 8000, 0, 8000, false},
		{"above_channels", 8000, 9, 8000, false},
		{"two_hours", 8000, 1, 8000 * 7200, true},
		{"over_two_hours", 8000, 1, 8000*7200 + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A sparse body exercises actual RIFF/data length and duration without
			// allocating a two-hour PCM fixture in memory.
			b := wav(1, tc.rate)[:44]
			size := int64(44) + int64(tc.frames)*int64(tc.channels)*2
			binary.LittleEndian.PutUint32(b[4:], uint32(size-8))
			binary.LittleEndian.PutUint16(b[22:], tc.channels)
			binary.LittleEndian.PutUint32(b[28:], tc.rate*uint32(tc.channels)*2)
			binary.LittleEndian.PutUint16(b[32:], tc.channels*2)
			binary.LittleEndian.PutUint32(b[40:], uint32(size-44))
			f, err := os.CreateTemp(t.TempDir(), "wav")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err = f.Write(b); err != nil {
				t.Fatal(err)
			}
			if err = f.Truncate(size); err != nil {
				t.Fatal(err)
			}
			if err = validateUploadWAV(f, size); (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}

// Versioned reads must return the exact object whose bytes are bound by the grant.
type versionedUploadStorage struct{ *uploadStorage }

func (s *versionedUploadStorage) PutVersion(ctx context.Context, key string, r io.Reader) (string, error) {
	return "fixture-version", s.Put(ctx, key, r)
}
func (s *versionedUploadStorage) GetVersion(ctx context.Context, key, version string) (io.ReadCloser, error) {
	if version != "fixture-version" {
		return nil, errors.New("unknown version")
	}
	return s.Get(ctx, key)
}
func (s *versionedUploadStorage) DeleteVersion(ctx context.Context, key, version string) error {
	if version != "fixture-version" {
		return errors.New("unknown version")
	}
	return s.Delete(ctx, key)
}
func TestV2VersionedUploadBindsGrantToExactAudioBytes(t *testing.T) {
	db := uploadDB(t)
	ctx := context.Background()
	stor := &versionedUploadStorage{&uploadStorage{objects: map[string][]byte{}}}
	repo := &V2Uploads{DB: db, Storage: stor, Versions: stor, Callers: []string{"spiffe://dictai/service/speech"}, Version: "cpu-v2-1", EngineRevision: "cpu-baseline-1", ConfigRevision: "config-1"}
	audio := wav(16000, 16000)
	in := application.V2UploadInput{OwnerID: "11111111-1111-4111-8111-111111111111", Anonymous: true, IdempotencyKey: "versioned", File: bytes.NewReader(audio)}
	got, err := repo.Submit(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	var sourceHash, fingerprint, version string
	var size int64
	if err = db.QueryRow(ctx, `SELECT s.sha256,s.byte_size,s.version_id,u.input_sha256 FROM audio_source_versions s JOIN speech_uploads u ON u.audio_id::text=s.audio_id JOIN audio_processing_grants g ON g.audio_id=s.audio_id WHERE g.job_id=$1`, got.JobID).Scan(&sourceHash, &size, &version, &fingerprint); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(audio)
	if sourceHash != hex.EncodeToString(sum[:]) || size != int64(len(audio)) || version != "fixture-version" {
		t.Fatalf("grant does not bind audio bytes: hash=%s size=%d version=%s", sourceHash, size, version)
	}
	if fingerprint == sourceHash {
		t.Fatal("request fingerprint must remain separate from audio digest")
	}
	original, err := repo.Original(ctx, got.AudioID, in.OwnerID)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	raw, err := io.ReadAll(original)
	if err != nil || !bytes.Equal(raw, audio) {
		t.Fatal("original differs from uploaded bytes", err)
	}
	in.File = bytes.NewReader(audio)
	replay, err := repo.Submit(ctx, in)
	if err != nil || replay.JobID != got.JobID {
		t.Fatal("versioned replay changed job", replay, err)
	}
	in.Language = "en"
	in.File = bytes.NewReader(audio)
	if _, err = repo.Submit(ctx, in); !errors.Is(err, application.ErrUploadConflict) {
		t.Fatal("changed options did not conflict", err)
	}
}
