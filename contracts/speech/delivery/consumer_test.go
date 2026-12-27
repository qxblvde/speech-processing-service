package delivery_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/nats-io/nats.go"
	"testing"
	"time"

	speech "github.com/DictAI/Microservices/contracts/speech"
	"github.com/DictAI/Microservices/contracts/speech/delivery"
	"github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/jackc/pgx/v5"
)

func TestInboxCrashReplayConflictAndAckBoundary(t *testing.T) {
	for _, point := range []string{"before_commit", "after_commit"} {
		t.Run(point, func(t *testing.T) {
			db := testsupport.Database(t)
			dir := t.TempDir()
			_, payload := testsupport.Ready(t, db, dir, testsupport.Transcript(t))
			ctx := context.Background()
			calls := 0
			c := &delivery.Consumer{DB: db, Name: "results", ArtifactDirectory: dir, Save: func(ctx context.Context, tx pgx.Tx, e speech.Ready, _ speech.Transcript) error {
				calls++
				b, _ := json.Marshal(e)
				_, err := tx.Exec(ctx, `INSERT INTO speech_results(job_id,audio_id,owner_user_id,processing_version,ready_event)VALUES($1,$2,$3,$4,$5)`, e.JobID, e.AudioID, e.Access.OwnerUserID, e.Version, b)
				return err
			}, Fault: func(p string) error {
				if p == point {
					return errors.New("crash")
				}
				return nil
			}}
			if terminal, err := c.Accept(ctx, payload); err == nil || terminal {
				t.Fatal("fault did not prevent ack")
			}
			c.Fault = nil
			for i := 0; i < 3; i++ {
				if terminal, err := c.Accept(ctx, payload); err != nil || !terminal {
					t.Fatal(terminal, err)
				}
			}
			var count int
			if err := db.QueryRow(ctx, `SELECT count(*) FROM speech_results`).Scan(&count); err != nil || count != 1 {
				t.Fatal(count, err)
			}
			want := 1
			if point == "before_commit" {
				want = 2
			}
			if calls != want {
				t.Fatal("incorrect replay", calls)
			}
			var e speech.Ready
			_ = json.Unmarshal(payload, &e)
			e.Access.OwnerUserID = "attacker"
			bad, _ := json.Marshal(e)
			if terminal, err := c.Accept(ctx, bad); err != nil || !terminal {
				t.Fatal("conflict not durably rejected", err)
			}
			if err := db.QueryRow(ctx, `SELECT count(*) FROM speech_downstream_dead_letters`).Scan(&count); err != nil || count != 1 {
				t.Fatal(count, err)
			}
		})
	}
}

func TestJetStreamCommitBeforeAckAndIndependentRecovery(t *testing.T) {
	db := testsupport.Database(t)
	dir := t.TempDir()
	_, payload := testsupport.Ready(t, db, dir, testsupport.Transcript(t))
	nc := testsupport.Broker(t)
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = js.AddStream(&nats.StreamConfig{Name: "DICTAI_SPEECH_EVENTS", Subjects: []string{speech.ReadySubject}, Storage: nats.FileStorage}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	c := &delivery.Consumer{DB: db, Name: "results", ArtifactDirectory: dir, Save: func(context.Context, pgx.Tx, speech.Ready, speech.Transcript) error { return nil }}
	go func() { done <- c.Run(ctx, nc) }()
	if _, err = js.Publish(speech.ReadySubject, payload); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		info, e := js.ConsumerInfo("DICTAI_SPEECH_EVENTS", "speech-results-v2")
		if e == nil && info.AckFloor.Stream >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	info, err := js.ConsumerInfo("DICTAI_SPEECH_EVENTS", "speech-results-v2")
	if err != nil || info.AckFloor.Stream != 1 {
		t.Fatal(info, err)
	}
	cancel()
	if err = <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A distinct summary consumer must still receive the historical event after
	// results has acknowledged it; it owns a separate durable inbox/consumer.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	c.Name = "summary"
	go func() { done <- c.Run(ctx, nc) }()
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		info, e := js.ConsumerInfo("DICTAI_SPEECH_EVENTS", "speech-summary-v2")
		if e == nil && info.AckFloor.Stream >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	info, err = js.ConsumerInfo("DICTAI_SPEECH_EVENTS", "speech-summary-v2")
	if err != nil || info.AckFloor.Stream != 1 {
		t.Fatal(info, err)
	}
	cancel()
	<-done
}
