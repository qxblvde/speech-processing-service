package persistence_test

import (
	"context"
	"strings"
	"testing"
	"time"

	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/testsupport"
)

func TestAttemptHistorySurvivesRetryAndRepositoryRestart(t *testing.T) {
	ctx := context.Background()
	db := testsupport.Database(t)
	r := &p.Repository{DB: db}
	j := job()
	if _, err := r.Create(ctx, j); err != nil {
		t.Fatal(err)
	}
	l, err := r.Acquire(ctx, j.ID, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, reason := range []p.FailureReason{p.ReasonDependency, p.ReasonTimeout} {
		if _, err = r.BeginStage(ctx, l, "asr", strings.Repeat("b", 64)); err != nil {
			t.Fatal(err)
		}
		if err = r.FailStage(ctx, l, "asr", reason, true, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = r.BeginStage(ctx, l, "asr", strings.Repeat("b", 64)); err != nil {
		t.Fatal(err)
	}
	if err = r.FinishStage(ctx, l, "asr", processed().Artifact); err != nil {
		t.Fatal(err)
	}
	r = &p.Repository{DB: db}
	rows, err := r.DB.Query(ctx, `SELECT attempt_number,state,reason,started_at,finished_at,retryable,next_attempt_at FROM speech_stage_attempts WHERE job_id=$1 ORDER BY attempt_number`, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	reasons := []string{"dependency_unavailable", "timed_out", "completed"}
	count := 0
	for rows.Next() {
		var n int
		var state, reason string
		var started, finished time.Time
		var retry bool
		var next *time.Time
		if err = rows.Scan(&n, &state, &reason, &started, &finished, &retry, &next); err != nil {
			t.Fatal(err)
		}
		if n != count+1 || reason != reasons[count] || finished.Before(started) {
			t.Fatalf("attempt history changed %d %s", n, reason)
		}
		if count < 2 && (state != "failed" || !retry || next == nil) {
			t.Fatal("missing failed attempt metadata")
		}
		if count == 2 && (state != "completed" || retry || next != nil) {
			t.Fatal("bad successful attempt")
		}
		count++
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("lost attempts: %d", count)
	}
}
