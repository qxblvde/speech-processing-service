package persistence_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/testsupport"
	"github.com/google/uuid"
)

func job() app.Job {
	return app.Job{ID: uuid.NewString(), RecordingID: uuid.NewString(), ProcessingVersion: "v1", Access: domain.AccessContext{OwnerUserID: uuid.NewString()}, TraceID: "trace", CausationID: "upload", EngineRevision: "cpu1", ConfigRevision: "cfg1"}
}
func processed() app.Processed {
	return app.Processed{Artifact: app.ArtifactRef{URI: "artifact://speech/job.json", SHA256: strings.Repeat("a", 64), SizeByte: 100}, SpeechState: domain.NoSpeech}
}
func TestJobsLifecycleDedupAndOwnerIsolation(t *testing.T) {
	ctx := context.Background()
	r := &p.Repository{DB: testsupport.Database(t)}
	j := job()
	created, err := r.Create(ctx, j)
	if err != nil {
		t.Fatal(err)
	}
	dup := j
	dup.ID = uuid.NewString()
	dup.TraceID = "other"
	same, err := r.Create(ctx, dup)
	if err != nil || same.ID != created.ID {
		t.Fatalf("dedup: %v", err)
	}
	bad := j
	bad.ConfigRevision = "changed"
	if _, err = r.Create(ctx, bad); !errors.Is(err, p.ErrConflict) {
		t.Fatalf("silent config change %v", err)
	}
	if _, err = r.GetForOwner(ctx, j.ID, "other"); !errors.Is(err, p.ErrNotFound) {
		t.Fatal("owner leak")
	}
	l, err := r.Acquire(ctx, j.ID, "worker1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Acquire(ctx, j.ID, "worker2", time.Minute); !errors.Is(err, p.ErrLeaseLost) {
		t.Fatal("double lease")
	}
	if err = r.Heartbeat(ctx, l, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err = r.Complete(ctx, l, processed()); err != nil {
		t.Fatal(err)
	}
	rec, err := r.GetForOwner(ctx, j.ID, j.Access.OwnerUserID)
	if err != nil || rec.State != "completed" || rec.Artifact == nil || rec.StartedAt == nil || rec.FinishedAt == nil {
		t.Fatalf("completion %+v %v", rec, err)
	}
	if err = r.Fail(ctx, l, app.StageASR, false); !errors.Is(err, p.ErrLeaseLost) {
		t.Fatal("terminal overwrite")
	}
	j.ID = uuid.NewString()
	j.ProcessingVersion = "v2"
	if _, err = r.Create(ctx, j); err != nil {
		t.Fatal("reprocess blocked", err)
	}
}
func TestConcurrentCreateAndLeaseFencing(t *testing.T) {
	ctx := context.Background()
	r := &p.Repository{DB: testsupport.Database(t)}
	j := job()
	var wg sync.WaitGroup
	ids := make(chan string, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			copy := j
			copy.ID = uuid.NewString()
			created, err := r.Create(ctx, copy)
			if err != nil {
				t.Error(err)
				return
			}
			ids <- created.ID
		}()
	}
	wg.Wait()
	close(ids)
	var id string
	for v := range ids {
		if id != "" && v != id {
			t.Fatal("two jobs")
		}
		id = v
	}
	old, err := r.Acquire(ctx, id, "old", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// Expiration uses DB time; no wall-clock sleep makes the race deterministic.
	if _, err = r.DB.Exec(ctx, `UPDATE speech_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE job_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	current, err := r.Acquire(ctx, id, "new", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if current.Generation <= old.Generation {
		t.Fatal("missing fencing")
	}
	if err = r.Complete(ctx, old, processed()); !errors.Is(err, p.ErrLeaseLost) {
		t.Fatal("stale completion")
	}
	if err = r.Heartbeat(ctx, old, time.Minute); !errors.Is(err, p.ErrLeaseLost) {
		t.Fatal("stale heartbeat")
	}
	if err = r.Complete(ctx, current, processed()); err != nil {
		t.Fatal(err)
	}
}
func TestCancellationAndStatusProjection(t *testing.T) {
	ctx := context.Background()
	r := &p.Repository{DB: testsupport.Database(t)}
	for _, running := range []bool{false, true} {
		j := job()
		if _, err := r.Create(ctx, j); err != nil {
			t.Fatal(err)
		}
		var l p.Lease
		if running {
			var err error
			l, err = r.Acquire(ctx, j.ID, "w", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := r.Cancel(ctx, j.ID, "foreign"); !errors.Is(err, p.ErrNotFound) {
			t.Fatal("foreign cancel")
		}
		if err := r.Cancel(ctx, j.ID, j.Access.OwnerUserID); err != nil {
			t.Fatal(err)
		}
		if running {
			if err := r.Complete(ctx, l, processed()); !errors.Is(err, p.ErrLeaseLost) {
				t.Fatal("completed cancelled job")
			}
			if err := r.AcknowledgeCancel(ctx, l); err != nil {
				t.Fatal(err)
			}
		}
		before, _ := r.GetForOwner(ctx, j.ID, j.Access.OwnerUserID)
		if before.State != "cancelled" {
			t.Fatal(before.State)
		}
		if err := r.Cancel(ctx, j.ID, j.Access.OwnerUserID); err != nil {
			t.Fatal(err)
		}
		after, _ := r.GetForOwner(ctx, j.ID, j.Access.OwnerUserID)
		if !before.CancelRequestedAt.Equal(*after.CancelRequestedAt) {
			t.Fatal("cancel time overwritten")
		}
	}
	j := job()
	if _, err := r.Create(ctx, j); err != nil {
		t.Fatal(err)
	}
	if _, err := r.DB.Exec(ctx, `INSERT INTO results(audio_id,workspace_id,upload_user_id)VALUES($1,$2,$3)`, j.RecordingID, uuid.NewString(), j.Access.OwnerUserID); err != nil {
		t.Fatal(err)
	}
	l, _ := r.Acquire(ctx, j.ID, "w", time.Minute)
	if err := r.Fail(ctx, l, app.StageDiarization, false); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := r.DB.QueryRow(ctx, `SELECT status FROM results_with_speech_status WHERE audio_id=$1`, j.RecordingID).Scan(&status); err != nil || status != "failed" {
		t.Fatalf("projection %s %v", status, err)
	}
}
func TestStageRetryBudgetAndCheckpointReuse(t *testing.T) {
	ctx := context.Background()
	r := &p.Repository{DB: testsupport.Database(t)}
	j := job()
	if _, err := r.Create(ctx, j); err != nil {
		t.Fatal(err)
	}
	l, _ := r.Acquire(ctx, j.ID, "w", time.Minute)
	hash := strings.Repeat("a", 64)
	if c, err := r.BeginStage(ctx, l, "asr", hash); err != nil || c != nil {
		t.Fatal(err)
	}
	if err := r.FinishStage(ctx, l, "asr", processed().Artifact); err != nil {
		t.Fatal(err)
	}
	if c, err := r.BeginStage(ctx, l, "asr", hash); err != nil || c == nil || c.Attempt != 1 {
		t.Fatal("upstream repeated", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := r.BeginStage(ctx, l, "diarization", hash); err != nil {
			t.Fatal(err)
		}
		if err := r.FailStage(ctx, l, "diarization", p.ReasonDependency, true, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.BeginStage(ctx, l, "diarization", hash); !errors.Is(err, p.ErrStageExhausted) {
		t.Fatal("unbounded retries", err)
	}
}
