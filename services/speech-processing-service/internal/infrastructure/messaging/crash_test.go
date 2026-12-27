package messaging

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

// The helper is a separate OS process. Its parent kills it at an observed
// boundary: no defers, graceful cancellation or in-memory state survive.
func TestWorkerCrashHelper(t *testing.T) {
	point := os.Getenv("DICTAI_CRASH_POINT")
	if point == "" {
		t.Skip("subprocess helper")
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(os.Getenv("DICTAI_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("DICTAI_CRASH_SCHEMA")
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	nc, err := nats.Connect(os.Getenv("DICTAI_CRASH_NATS"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	broker, err := NewBroker(nc, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fault := func(at string) error {
		if at == point {
			fmt.Println("CRASH_READY")
			select {} // parent must SIGKILL, even while a DB transaction is open
		}
		return nil
	}
	repo := &p.Repository{DB: db}
	delivery := &Delivery{Repository: repo, Publisher: broker, fault: fault}
	if strings.Contains(point, "publish") {
		_, err = delivery.DispatchOnce(ctx)
	} else {
		files, openErr := p.NewFileArtifacts(os.Getenv("DICTAI_CRASH_FILES"))
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer files.Close()
		base := app.ProcessAudio{Preparation: testPreparation{file: os.Getenv("DICTAI_CRASH_SOURCE")}, ASR: testASR{log: os.Getenv("DICTAI_CRASH_LOG")}, Diarization: testDiar{}, Timeout: time.Minute}
		w := &Worker{Broker: broker, Delivery: delivery, fault: fault, Config: WorkerConfig{ID: "crash-worker", Workers: 1, LeaseTTL: time.Second, Heartbeat: 100 * time.Millisecond, RetryDelay: 20 * time.Millisecond, Ready: func() bool { return true }}}
		w.Factory = func(l p.Lease) (Processor, error) {
			return &CheckpointPipeline{Repository: repo, Files: files, Lease: l, Base: base, fault: fault}, nil
		}
		err = w.Once(ctx)
	}
	t.Fatalf("crash boundary not reached: %v", err)
}

func killAt(t *testing.T, e *environment, point, files, log string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestWorkerCrashHelper$", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), "DICTAI_CRASH_POINT="+point, "DICTAI_CRASH_SCHEMA="+e.repo.DB.Config().ConnConfig.RuntimeParams["search_path"], "DICTAI_CRASH_NATS="+e.server.ClientURL(), "DICTAI_CRASH_FILES="+files, "DICTAI_CRASH_SOURCE="+e.base.Preparation.(testPreparation).file, "DICTAI_CRASH_LOG="+log)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	ready := make(chan bool, 1)
	go func() {
		scanner := bufio.NewScanner(pipe)
		for scanner.Scan() {
			if scanner.Text() == "CRASH_READY" {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("helper exited before crash boundary")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("helper did not reach crash boundary")
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Wait(); err == nil {
		t.Fatal("helper survived SIGKILL")
	}
}

func expireLease(t *testing.T, e *environment, j app.Job) {
	t.Helper()
	if _, err := e.repo.DB.Exec(context.Background(), `UPDATE speech_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE job_id=$1 AND state='running'`, j.ID); err != nil {
		t.Fatal(err)
	}
}

func TestSIGKILLCheckpointAndCommitRecovery(t *testing.T) {
	for _, point := range []string{"after_checkpoint:prepare_audio", "after_checkpoint:asr", "after_checkpoint:diarization", "after_checkpoint:timeline_fusion", "before_canonical", "after_canonical", "after_checkpoint:persist_canonical", "before_terminal_commit", "after_terminal_commit", "before_ack", "after_ack"} {
		t.Run(point, func(t *testing.T) {
			e := setup(t)
			// Both processes use this durable directory. Replace the initially
			// empty adapter; no private handle from the child is reused.
			directory := t.TempDir()
			files, err := p.NewFileArtifacts(directory)
			if err != nil {
				t.Fatal(err)
			}
			e.files.Close()
			e.files = files
			log := filepath.Join(t.TempDir(), "asr-calls")
			e.base.ASR = testASR{log: log}
			j := newJob()
			if _, err = e.delivery.Submit(context.Background(), j); err != nil {
				t.Fatal(err)
			}
			dispatch(t, e)
			killAt(t, e, point, directory, log)
			expireLease(t, e, j)
			if point != "after_ack" {
				process(t, e)
			}
			assertState(t, e, j, "completed")
			dispatch(t, e)
			b, err := os.ReadFile(log)
			if err != nil || strings.Count(string(b), "inference\n") != 1 {
				t.Fatalf("ASR replayed: %q %v", b, err)
			}
			var stages, events, running int
			if err = e.repo.DB.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM speech_job_stages WHERE state='completed'),(SELECT count(*) FROM speech_outbox WHERE subject=$1),(SELECT count(*) FROM speech_stage_attempts WHERE state='running')`, Ready).Scan(&stages, &events, &running); err != nil {
				t.Fatal(err)
			}
			if stages != 5 || events != 1 || running != 0 {
				t.Fatalf("non-atomic recovery: %d %d %d", stages, events, running)
			}
			info, err := e.broker.JS.StreamInfo(EventsStream)
			if err != nil || info.State.Msgs != 1 {
				t.Fatalf("completion duplicated: %v %v", info, err)
			}
		})
	}
}

func TestSIGKILLPublicationRecovery(t *testing.T) {
	for _, point := range []string{"before_publish", "after_publish"} {
		t.Run(point, func(t *testing.T) {
			e := setup(t)
			j := newJob()
			if _, err := e.delivery.Submit(context.Background(), j); err != nil {
				t.Fatal(err)
			}
			killAt(t, e, point, "", "")
			dispatch(t, e)
			process(t, e)
			assertState(t, e, j, "completed")
			info, err := e.broker.JS.StreamInfo(JobsStream)
			if err != nil || info.State.Msgs != 1 {
				t.Fatalf("request publication lost/duplicated: %v %v", info, err)
			}
		})
	}
}

func TestNATSRestartRetainsPendingRequest(t *testing.T) {
	e := setup(t)
	j := newJob()
	if _, err := e.delivery.Submit(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	port := e.server.Addr().(*net.TCPAddr).Port
	e.nc.Close()
	e.server.Shutdown()
	e.server.WaitForShutdown()
	e.server = startNATS(t, e.natsStore, port)
	reconnect(t, e)
	process(t, e)
	assertState(t, e, j, "completed")
}

func reconnect(t *testing.T, e *environment) {
	t.Helper()
	var err error
	e.nc, err = nats.Connect(e.server.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.nc.Close)
	e.broker, err = NewBroker(e.nc, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	e.delivery.Publisher = e.broker
	e.worker.Broker = e.broker
}

func TestLostConnectionInterruptsAndResumesInference(t *testing.T) {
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
	e.nc.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("broker loss hidden")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("lost connection did not interrupt inference")
	}
	expireLease(t, e, j)
	reconnect(t, e)
	e.base.ASR = testASR{calls: &e.asr}
	process(t, e)
	assertState(t, e, j, "completed")
	if e.prep.Load() != 1 || e.asr.Load() != 2 {
		t.Fatal("completed preparation repeated or interrupted ASR not retried")
	}
}
