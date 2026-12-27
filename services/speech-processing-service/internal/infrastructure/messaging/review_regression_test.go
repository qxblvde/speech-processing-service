package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
)

func TestPublicationDeadlinesSpendBudgetAndBackoff(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	j := newJob()
	if _, err := e.delivery.Submit(ctx, j); err != nil {
		t.Fatal(err)
	}
	e.delivery.Publisher = publisherFunc(func(ctx context.Context, _, _ string, _ []byte) error { <-ctx.Done(); return ctx.Err() })
	for attempt := 1; attempt <= 32; attempt++ {
		// First exercise the real five-second PubAck deadline; subsequent calls
		// use a short parent deadline and must still persist after cancellation.
		call := ctx
		cancel := func() {}
		if attempt > 1 {
			call, cancel = context.WithTimeout(ctx, 15*time.Millisecond)
		}
		did, err := e.delivery.DispatchOnce(call)
		cancel()
		if !did || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("attempt%d: %t %v", attempt, did, err)
		}
		var count int
		var reason string
		var backoffOK bool
		if err = e.repo.DB.QueryRow(ctx, `SELECT publish_attempts,last_reason,CASE WHEN publish_attempts<32 THEN next_attempt_at>clock_timestamp() ELSE next_attempt_at IS NULL END FROM speech_outbox WHERE job_id=$1`, j.ID).Scan(&count, &reason, &backoffOK); err != nil {
			t.Fatal(err)
		}
		if count != attempt || !backoffOK || reason == "" {
			t.Fatalf("unrecorded timeout: count=%d reason=%q backoff=%t", count, reason, backoffOK)
		}
		if did, err = e.delivery.DispatchOnce(ctx); did || err != nil {
			t.Fatal("backoff/exhaustion bypassed", err)
		}
		if attempt < 32 {
			if _, err = e.repo.DB.Exec(ctx, `UPDATE speech_outbox SET next_attempt_at=clock_timestamp() WHERE job_id=$1`, j.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	var dead int
	if err := e.repo.DB.QueryRow(ctx, `SELECT count(*) FROM speech_dead_letters WHERE job_id=$1 AND reason='delivery_exhausted'`, j.ID).Scan(&dead); err != nil || dead != 1 {
		t.Fatalf("timeout exhaustion invisible: %d %v", dead, err)
	}
	if err := e.delivery.ResumePublication(ctx, EventID(j.ID, "request")); err != nil {
		t.Fatal(err)
	}
	e.delivery.Publisher = e.broker
	dispatch(t, e)
	process(t, e)
	assertState(t, e, j, "completed")
}

func TestRecoveryAdvancesPastBacklogAndRepairedRows(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	// Fresh/pending requests need no repair; stale published requests and absent
	// outboxes do. More actionable rows than one batch must eventually advance.
	for i := 0; i < 220; i++ {
		j := newJob()
		if i < 140 {
			if _, err := e.delivery.Submit(ctx, j); err != nil {
				t.Fatal(err)
			}
			if i < 100 {
				age := "0 seconds"
				if i >= 40 {
					age = "2 hours"
				}
				if _, err := e.repo.DB.Exec(ctx, `UPDATE speech_outbox SET published_at=clock_timestamp()-$2::interval WHERE job_id=$1`, j.ID, age); err != nil {
					t.Fatal(err)
				}
			}
		} else if _, err := e.repo.Create(ctx, j); err != nil {
			t.Fatal(err)
		}
		if _, err := e.repo.DB.Exec(ctx, `UPDATE speech_jobs SET accepted_at=clock_timestamp()-interval '1 day' WHERE job_id=$1`, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	cancelled := newJob()
	if _, err := e.delivery.Submit(ctx, cancelled); err != nil {
		t.Fatal(err)
	}
	if _, err := e.repo.Acquire(ctx, cancelled.ID, "lost-worker", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := e.repo.Cancel(ctx, cancelled.ID, cancelled.Access.OwnerUserID); err != nil {
		t.Fatal(err)
	}
	expireLease(t, e, cancelled)
	terminal := newJob()
	if _, err := e.repo.Create(ctx, terminal); err != nil {
		t.Fatal(err)
	}
	if err := e.repo.Cancel(ctx, terminal.ID, terminal.Access.OwnerUserID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := e.delivery.Recover(ctx, 100); err != nil {
			t.Fatal(err)
		}
	}
	assertState(t, e, cancelled, "cancelled")
	var requests, failures, stillStale int
	if err := e.repo.DB.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM speech_outbox WHERE subject=$1),
 (SELECT count(*) FROM speech_outbox WHERE subject=$2),
 (SELECT count(*) FROM speech_outbox WHERE subject=$1 AND published_at<clock_timestamp()-interval '60 seconds')`, Requested, Failed).Scan(&requests, &failures, &stillStale); err != nil {
		t.Fatal(err)
	}
	if requests != 221 || failures != 2 || stillStale != 0 {
		t.Fatalf("recovery starved: requests=%d failures=%d stale=%d", requests, failures, stillStale)
	}
}

func TestRestartCannotResetTotalProcessingTimeout(t *testing.T) {
	for _, age := range []string{"7 hours", "45 minutes"} {
		t.Run(age, func(t *testing.T) {
			e := setup(t)
			ctx := context.Background()
			// Keep the configured timeout above the duration-based budget. The
			// older attempt represents a lost worker with an active ASR stage.
			e.base.Timeout = 6 * time.Hour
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
			if _, err = e.repo.DB.Exec(ctx, `UPDATE speech_jobs SET processing_started_at=clock_timestamp()-$2::interval,lease_until=clock_timestamp()-interval '1 second' WHERE job_id=$1`, j.ID, age); err != nil {
				t.Fatal(err)
			}
			dispatch(t, e)
			process(t, e)
			assertState(t, e, j, "failed")
			if e.asr.Load() != 0 || e.diar.Load() != 0 || (age == "7 hours" && e.prep.Load() != 0) {
				t.Fatal("new stage ran after total deadline")
			}
			var failed, terminal, reason string
			var attempts, events, inbox int
			if err = e.repo.DB.QueryRow(ctx, `SELECT failure_stage,state,
 (SELECT reason FROM speech_stage_attempts WHERE job_id=$1 AND stage='asr'),
 (SELECT count(*) FROM speech_stage_attempts WHERE job_id=$1 AND state='running'),
 (SELECT count(*) FROM speech_outbox WHERE job_id=$1 AND subject=$2),
 (SELECT count(*) FROM speech_inbox WHERE job_id=$1 AND state='failed') FROM speech_jobs WHERE job_id=$1`, j.ID, Failed).Scan(&failed, &terminal, &reason, &attempts, &events, &inbox); err != nil {
				t.Fatal(err)
			}
			if failed != string(app.StageTimeout) || terminal != "failed" || reason != string(p.ReasonTimeout) || attempts != 0 || events != 1 || inbox != 1 {
				t.Fatal("timeout not atomically recorded", failed, terminal, reason, attempts, events, inbox)
			}
			dispatch(t, e)
			msg, err := e.broker.JS.GetLastMsg(EventsStream, Failed)
			if err != nil {
				t.Fatal(err)
			}
			var wire event
			if err = json.Unmarshal(msg.Data, &wire); err != nil {
				t.Fatal(err)
			}
			if wire.Error == nil || wire.Error.Code != "processing_failed" || wire.Error.Retryable || !strings.Contains(wire.Error.Message, "timeout") {
				t.Fatal("incorrect timeout event")
			}
		})
	}
}
