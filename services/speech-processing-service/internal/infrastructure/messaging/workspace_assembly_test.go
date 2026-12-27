package messaging

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

// Cross-module test actor. All lifecycle/cleanup components are production
// implementations; only the expensive ASR/diarization ports use bounded fixtures.
func TestWorkspaceAssemblyActor(t *testing.T) {
	mode := os.Getenv("DICTAI_WORKSPACE_ACTOR")
	if mode == "" {
		t.Skip("assembled integration actor")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if mode == "broker" {
		s := startNATS(t, os.Getenv("DICTAI_ASSEMBLY_NATS_STORE"), -1)
		defer func() { s.Shutdown(); s.WaitForShutdown() }()
		fmt.Println("BROKER " + s.ClientURL())
		<-ctx.Done()
		return
	}
	cfg, e := pgxpool.ParseConfig(os.Getenv("DICTAI_TEST_DATABASE_URL"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("DICTAI_ASSEMBLY_SCHEMA")
	cfg.MaxConns = 16
	db, e := pgxpool.NewWithConfig(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	nc, e := nats.Connect(os.Getenv("DICTAI_ASSEMBLY_NATS"))
	if e != nil {
		t.Fatal(e)
	}
	defer nc.Close()
	broker, e := NewBroker(nc, 1, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	files, e := p.NewFileArtifacts(os.Getenv("DICTAI_ASSEMBLY_ARTIFACTS"))
	if e != nil {
		t.Fatal(e)
	}
	defer files.Close()
	files.DB = db
	if mode == "cleanup" {
		files.CleanupFault = func() error {
			if _, e := os.Stat(os.Getenv("DICTAI_ASSEMBLY_FAIL_FILE")); e == nil {
				fmt.Println("PARTIAL_DELETE")
				return fmt.Errorf("injected after physical unlink")
			}
			return nil
		}
		go workspacecleanup.Run(ctx, db, "files", func(ctx context.Context, w string) error {
			if e := workspacecleanup.CleanupTemp(os.Getenv("TMPDIR"), w, "dictai-audio-"); e != nil {
				return e
			}
			return files.CleanWorkspace(ctx, db, w)
		})
		go workspacecleanup.Run(ctx, db, "broker", func(ctx context.Context, w string) error { return workspacecleanup.CleanBroker(ctx, db, broker.JS, w) })
		fmt.Println("CLEANUP_READY")
		<-ctx.Done()
		return
	}
	repo := &p.Repository{DB: db}
	delivery := &Delivery{Repository: repo, Publisher: broker}
	j := newJob()
	j.ID = os.Getenv("DICTAI_ASSEMBLY_JOB")
	j.RecordingID = j.ID
	j.Access.OwnerUserID = os.Getenv("DICTAI_ASSEMBLY_OWNER")
	w := os.Getenv("DICTAI_ASSEMBLY_WORKSPACE")
	j.Access.WorkspaceID = &w
	if w == "" {
		j.Access.WorkspaceID = nil
	}
	if _, e = delivery.Submit(ctx, j); mode == "replay" {
		if e == nil {
			t.Fatal("deleted request resurrected")
		}
		return
	} else if e != nil {
		t.Fatal(e)
	}
	if _, e = delivery.DispatchOnce(ctx); e != nil {
		t.Fatal(e)
	}
	source := filepath.Join(t.TempDir(), "source.wav")
	if e = os.WriteFile(source, []byte("fixture source"), 0600); e != nil {
		t.Fatal(e)
	}
	asr := testASR{}
	if mode == "active" {
		asr.fn = func(ctx context.Context) error { fmt.Println("ASR_READY"); <-ctx.Done(); return ctx.Err() }
	}
	worker := &Worker{Broker: broker, Delivery: delivery, Config: WorkerConfig{ID: "assembled-worker", Workers: 1, LeaseTTL: time.Second, Heartbeat: 100 * time.Millisecond, RetryDelay: 20 * time.Millisecond, Ready: func() bool { return true }}}
	worker.Factory = func(l p.Lease) (Processor, error) {
		return &CheckpointPipeline{Repository: repo, Files: files, Lease: l, Base: app.ProcessAudio{Preparation: testPreparation{file: source}, ASR: asr, Diarization: testDiar{}, Timeout: 30 * time.Second}}, nil
	}
	e = worker.Once(ctx)
	if mode == "active" {
		var cancelled bool
		if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM workspace_deletions WHERE workspace_id=cleanup_scope($1,$2))`, w, j.Access.OwnerUserID).Scan(&cancelled); err != nil || !cancelled {
			t.Fatal("active job did not observe deletion", e, err)
		}
		fmt.Println("CANCELLED")
		return
	}
	if e != nil {
		t.Fatal(e)
	}
	if _, e = delivery.DispatchOnce(ctx); e != nil {
		t.Fatal(e)
	}
}
