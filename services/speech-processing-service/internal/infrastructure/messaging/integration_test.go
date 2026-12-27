package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/testsupport"
	"github.com/google/uuid"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func startNATS(t *testing.T, store string, port int) *server.Server {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: port, JetStream: true, StoreDir: store, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		s.Shutdown()
		t.Fatal("NATS did not start")
	}
	return s
}

type testPrepared struct{ input app.AudioInput }

func (p testPrepared) Audio() app.AudioInput { return p.input }
func (p testPrepared) Close() error          { return nil }

type testPreparation struct {
	file  string
	calls *atomic.Int32
}

func (p testPreparation) PrepareAudio(context.Context, app.AudioRequest) (app.PreparedAudio, error) {
	if p.calls != nil {
		p.calls.Add(1)
	}
	return testPrepared{app.AudioInput{Path: p.file, DurationUS: 1000000, SampleRate: 16000, Channels: 1, BitsPerSample: 16, Windows: []app.AudioWindow{{Index: 0, StartUS: 0, EndUS: 1000000}}}}, nil
}

type testASR struct {
	calls   *atomic.Int32
	log     string
	silence bool
	fn      func(context.Context) error
}

func (a testASR) Transcribe(ctx context.Context, _ app.AudioInput, _ app.ASROptions) (app.ASRResult, error) {
	if a.calls != nil {
		a.calls.Add(1)
	}
	if a.log != "" {
		f, err := os.OpenFile(a.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return app.ASRResult{}, err
		}
		_, err = f.WriteString("inference\n")
		if err == nil {
			err = f.Sync()
		}
		f.Close()
		if err != nil {
			return app.ASRResult{}, err
		}
	}
	if a.fn != nil {
		if err := a.fn(ctx); err != nil {
			return app.ASRResult{}, err
		}
	}
	r := app.ASRResult{State: domain.NoSpeech, Provenance: domain.EngineVersion{Role: "asr", Name: "fake-asr", Model: "fixture", Revision: "test1"}}
	if !a.silence {
		r.State = domain.SpeechDetected
		r.Output.Segments = []transcript.ASRSegment{{Interval: domain.Interval{StartUS: 0, EndUS: 1000000}, Text: "fixture speech", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{}}}
	}
	return r, nil
}

type testDiar struct {
	calls   *atomic.Int32
	silence bool
	fn      func(context.Context) error
}

func (d testDiar) Diarize(ctx context.Context, _ app.AudioInput) (app.DiarizationResult, error) {
	if d.calls != nil {
		d.calls.Add(1)
	}
	if d.fn != nil {
		if err := d.fn(ctx); err != nil {
			return app.DiarizationResult{}, err
		}
	}
	r := app.DiarizationResult{State: domain.NoSpeech, Provenance: domain.EngineVersion{Role: "diarization", Name: "fake-diar", Model: "fixture", Revision: "test2"}}
	if !d.silence {
		r.State = domain.SpeechDetected
		r.Turns = []transcript.SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 1000000}, RawSpeakerID: "local-0"}}
	}
	return r, nil
}
func newJob() app.Job {
	return app.Job{ID: uuid.NewString(), RecordingID: uuid.NewString(), ProcessingVersion: "v1", Access: domain.AccessContext{OwnerUserID: uuid.NewString()}, TraceID: "trace1", CausationID: "upload1", EngineRevision: "cpu-baseline-1", ConfigRevision: "cfg1"}
}

type environment struct {
	repo            *p.Repository
	files           *p.FileArtifacts
	server          *server.Server
	nc              *nats.Conn
	broker          *Broker
	delivery        *Delivery
	worker          *Worker
	base            app.ProcessAudio
	natsStore       string
	asr, diar, prep atomic.Int32
}

func setup(t *testing.T) *environment {
	t.Helper()
	e := &environment{repo: &p.Repository{DB: testsupport.Database(t)}}
	e.natsStore = t.TempDir()
	e.server = startNATS(t, e.natsStore, -1)
	t.Cleanup(func() { e.server.Shutdown(); e.server.WaitForShutdown() })
	var err error
	e.nc, err = nats.Connect(e.server.ClientURL(), nats.Timeout(2*time.Second), nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.nc.Close)
	e.broker, err = NewBroker(e.nc, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	e.files, err = p.NewFileArtifacts(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.files.Close() })
	file := filepath.Join(t.TempDir(), "source.wav")
	if err = os.WriteFile(file, []byte("bounded fixture bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	e.base = app.ProcessAudio{Preparation: testPreparation{file: file, calls: &e.prep}, ASR: testASR{calls: &e.asr}, Diarization: testDiar{calls: &e.diar}, Timeout: 5 * time.Second}
	e.delivery = &Delivery{Repository: e.repo, Publisher: e.broker}
	e.worker = &Worker{Broker: e.broker, Delivery: e.delivery, Config: WorkerConfig{ID: "fixture-worker", Workers: 1, LeaseTTL: time.Second, Heartbeat: 100 * time.Millisecond, RetryDelay: 20 * time.Millisecond, Ready: func() bool { return true }}}
	e.worker.Factory = func(l p.Lease) (Processor, error) {
		return &CheckpointPipeline{Repository: e.repo, Files: e.files, Lease: l, Base: e.base, Backoff: 0}, nil
	}
	return e
}
func dispatch(t *testing.T, e *environment) {
	t.Helper()
	ctx, c := context.WithTimeout(context.Background(), 10*time.Second)
	defer c()
	for i := 0; i < 10; i++ {
		did, err := e.delivery.DispatchOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !did {
			return
		}
	}
	t.Fatal("outbox did not drain")
}
func process(t *testing.T, e *environment) {
	t.Helper()
	ctx, c := context.WithTimeout(context.Background(), 10*time.Second)
	defer c()
	for {
		err := e.worker.Once(ctx)
		if err == nil {
			return
		}
		if ctx.Err() != nil || (!errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded)) {
			t.Fatal(err)
		}
	}
}
func assertState(t *testing.T, e *environment, j app.Job, state string) {
	t.Helper()
	r, err := e.repo.GetForOwner(context.Background(), j.ID, j.Access.OwnerUserID)
	if err != nil || r.State != state {
		t.Fatalf("state=%s want=%s err=%v", r.State, state, err)
	}
}

func TestDurablePipelineDedupAndCanonicalEvents(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	j := newJob()
	if _, err := e.delivery.Submit(ctx, j); err != nil {
		t.Fatal(err)
	}
	dup := j
	dup.ID = uuid.NewString()
	if existing, err := e.delivery.Submit(ctx, dup); err != nil || existing.ID != j.ID {
		t.Fatalf("duplicate upload %v", err)
	}
	dispatch(t, e)
	process(t, e)
	assertState(t, e, j, "completed")
	dispatch(t, e)
	var jobs, events, stages int
	if err := e.repo.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM speech_jobs),(SELECT count(*) FROM speech_outbox WHERE subject=$1),(SELECT count(*) FROM speech_job_stages WHERE state='completed')`, Ready).Scan(&jobs, &events, &stages); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || events != 1 || stages != 5 || e.asr.Load() != 1 || e.diar.Load() != 1 {
		t.Fatalf("duplicate work %d %d %d %d %d", jobs, events, stages, e.asr.Load(), e.diar.Load())
	}
	// Publish an actual duplicate outside the broker's short dedup window by
	// using a distinct transport Msg-Id; logical event/job identifiers stay fixed.
	r := Request{Subject: Requested, EventID: EventID(j.ID, "request"), Job: j}
	payload, _ := encode(r)
	if err := e.broker.Publish(ctx, "transport-replay", Requested, payload); err != nil {
		t.Fatal(err)
	}
	process(t, e)
	if e.asr.Load() != 1 || e.diar.Load() != 1 {
		t.Fatal("terminal job reprocessed")
	}
	message, err := e.broker.JS.GetLastMsg(EventsStream, Ready)
	if err != nil {
		t.Fatal(err)
	}
	var wire event
	if err = json.Unmarshal(message.Data, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Result == nil || wire.Result.Artifact.Kind != "canonical_transcript" || wire.Result.Preview.Speakers != 1 || strings.Contains(string(message.Data), "fixture speech") {
		t.Fatal("invalid/unbounded completion event")
	}
	if output := os.Getenv("DICTAI_TEST_WIRE_DIR"); output != "" {
		if err = os.MkdirAll(output, 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(output, "ready.json"), message.Data, 0600); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(output, "requested.json"), payload, 0600); err != nil {
			t.Fatal(err)
		}
		var canonical domain.Transcript
		ref := app.ArtifactRef{URI: wire.Result.Artifact.StorageRef, SHA256: wire.Result.Artifact.SHA256, SizeByte: wire.Result.Artifact.SizeBytes}
		if err = e.files.GetJSON(ctx, ref, &canonical); err != nil {
			t.Fatal(err)
		}
		canonicalJSON, err := json.Marshal(canonical)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(output, "canonical.json"), canonicalJSON, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
func TestStageRetryReusesSuccessfulUpstream(t *testing.T) {
	e := setup(t)
	e.base.Diarization = testDiar{calls: &e.diar, fn: func(context.Context) error {
		if e.diar.Load() == 1 {
			return app.ErrRuntimeBusy
		}
		return nil
	}}
	j := newJob()
	if _, err := e.delivery.Submit(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	process(t, e)
	assertState(t, e, j, "queued")
	time.Sleep(30 * time.Millisecond)
	process(t, e)
	assertState(t, e, j, "completed")
	if e.asr.Load() != 1 || e.diar.Load() != 2 || e.prep.Load() != 1 {
		t.Fatalf("upstream repeated: asr=%d diar=%d prep=%d", e.asr.Load(), e.diar.Load(), e.prep.Load())
	}
}
func TestExhaustedStageIsFailedAndVisible(t *testing.T) {
	e := setup(t)
	e.base.Diarization = testDiar{calls: &e.diar, fn: func(context.Context) error { return app.ErrRuntimeBusy }}
	j := newJob()
	if _, err := e.delivery.Submit(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	for i := 0; i < 3; i++ {
		process(t, e)
		time.Sleep(30 * time.Millisecond)
	}
	assertState(t, e, j, "failed")
	if e.diar.Load() != 3 || e.asr.Load() != 1 {
		t.Fatal("wrong stage budget")
	}
	var dead int
	if err := e.repo.DB.QueryRow(context.Background(), `SELECT count(*) FROM speech_dead_letters WHERE job_id=$1`, j.ID).Scan(&dead); err != nil || dead == 0 {
		t.Fatal("failed job invisible", err)
	}
	dispatch(t, e)
	msg, err := e.broker.JS.GetLastMsg(EventsStream, Failed)
	if err != nil {
		t.Fatal(err)
	}
	if output := os.Getenv("DICTAI_TEST_WIRE_DIR"); output != "" {
		if err = os.WriteFile(filepath.Join(output, "failed.json"), msg.Data, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
func TestPreparationCheckpointSupportsSourceOver50MiB(t *testing.T) {
	e := setup(t)
	path := filepath.Join(t.TempDir(), "long-source.wav")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Truncate(51 << 20); err != nil {
		t.Fatal(err)
	}
	f.Close()
	e.base.Preparation = testPreparation{file: path, calls: &e.prep}
	j := newJob()
	if _, err = e.delivery.Submit(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	process(t, e)
	assertState(t, e, j, "completed")
	var refJSON []byte
	if err = e.repo.DB.QueryRow(context.Background(), `SELECT artifact FROM speech_job_stages WHERE job_id=$1 AND stage='prepare_audio'`, j.ID).Scan(&refJSON); err != nil {
		t.Fatal(err)
	}
	var ref app.ArtifactRef
	if err = json.Unmarshal(refJSON, &ref); err != nil {
		t.Fatal(err)
	}
	var manifest audioManifest
	if err = e.files.GetJSON(context.Background(), ref, &manifest); err != nil {
		t.Fatal(err)
	}
	if ref.SizeByte >= 1<<20 || manifest.Source.SizeByte != 51<<20 {
		t.Fatal("raw source used as manifest checkpoint")
	}
}
func TestPoisonAndUnknownJobNeverStartInference(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	if err := e.broker.Publish(ctx, "poison", Requested, []byte(`{"access_token":"private-secret"}`)); err != nil {
		t.Fatal(err)
	}
	process(t, e)
	j := newJob()
	b, _ := encode(Request{Subject: Requested, EventID: EventID(j.ID, "request"), Job: j})
	if err := e.broker.Publish(ctx, "unknown", Requested, b); err != nil {
		t.Fatal(err)
	}
	process(t, e)
	var count int
	if err := e.repo.DB.QueryRow(ctx, `SELECT count(*) FROM speech_dead_letters`).Scan(&count); err != nil || count != 2 {
		t.Fatal("missing poison records", err)
	}
	if e.asr.Load() != 0 {
		t.Fatal("untrusted job executed")
	}
	var leaked int
	if err := e.repo.DB.QueryRow(ctx, `SELECT count(*) FROM speech_dead_letters WHERE row_to_json(speech_dead_letters)::text LIKE '%private-secret%'`).Scan(&leaked); err != nil || leaked != 0 {
		t.Fatal("secret stored in DLQ")
	}
}
func TestAckHeartbeatAndRunningCancellation(t *testing.T) {
	e := setup(t)
	started := make(chan struct{})
	e.base.ASR = testASR{calls: &e.asr, fn: func(ctx context.Context) error { close(started); <-ctx.Done(); return ctx.Err() }}
	j := newJob()
	if _, err := e.delivery.Submit(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	done := make(chan error, 1)
	go func() { done <- e.worker.Once(context.Background()) }()
	<-started
	// Longer than AckWait; heartbeats prevent broker redelivery while inference
	// owns the DB lease. Explicit cancellation must join work before final state.
	time.Sleep(1200 * time.Millisecond)
	info, err := e.broker.JS.ConsumerInfo(JobsStream, Consumer)
	if err != nil {
		t.Fatal(err)
	}
	if info.NumRedelivered != 0 {
		t.Fatal("ack lease expired during inference")
	}
	if err = e.repo.Cancel(context.Background(), j.ID, j.Access.OwnerUserID); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not stop work")
	}
	assertState(t, e, j, "cancelled")
	if e.diar.Load() != 0 {
		t.Fatal("new stage after cancellation")
	}
}
func TestNATSConfigParses(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	config := filepath.Join(filepath.Dir(file), "../../../../../infra/nats/nats.conf")
	if _, err := os.Stat(filepath.Join(filepath.Dir(config), "../../secrets/nats-tls/server-cert.pem")); os.IsNotExist(err) {
		t.Skip("operator-provisioned NATS TLS material is not available")
	}
	if _, err := server.ProcessConfigFile(config); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryFinishesCancellationAfterWorkerLoss(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	j := newJob()
	if _, err := e.delivery.Submit(ctx, j); err != nil {
		t.Fatal(err)
	}
	l, err := e.repo.Acquire(ctx, j.ID, "lost-worker", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.repo.BeginStage(ctx, l, "asr", strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if err = e.repo.Cancel(ctx, j.ID, j.Access.OwnerUserID); err != nil {
		t.Fatal(err)
	}
	expireLease(t, e, j)
	if err = e.delivery.Recover(ctx, 100); err != nil {
		t.Fatal(err)
	}
	assertState(t, e, j, "cancelled")
	var attempts, events int
	if err = e.repo.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM speech_stage_attempts WHERE reason='cancelled' AND state='failed'),(SELECT count(*) FROM speech_outbox WHERE subject=$1)`, Failed).Scan(&attempts, &events); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || events != 1 {
		t.Fatal("cancellation recovery incomplete")
	}
}

type publisherFunc func(context.Context, string, string, []byte) error

func (f publisherFunc) Publish(c context.Context, id, s string, b []byte) error {
	return f(c, id, s, b)
}
func TestOutboxBrokerLossAndBoundedPublicationRecovery(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	j := newJob()
	if _, err := e.delivery.Submit(ctx, j); err != nil {
		t.Fatal(err)
	}
	e.delivery.Publisher = publisherFunc(func(context.Context, string, string, []byte) error { return errors.New("offline") })
	for i := 0; i < 32; i++ {
		if _, err := e.repo.DB.Exec(ctx, `UPDATE speech_outbox SET next_attempt_at=clock_timestamp() WHERE published_at IS NULL`); err != nil {
			t.Fatal(err)
		}
		if did, err := e.delivery.DispatchOnce(ctx); !did || err == nil {
			t.Fatal("outage was hidden")
		}
	}
	if did, err := e.delivery.DispatchOnce(ctx); did || err != nil {
		t.Fatal("unbounded publication loop")
	}
	e.delivery.Publisher = e.broker
	if err := e.delivery.ResumePublication(ctx, EventID(j.ID, "request")); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	process(t, e)
	assertState(t, e, j, "completed")
}
