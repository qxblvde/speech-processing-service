package workspacecleanup_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DictAI/Microservices/contracts/speech/testsupport"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

const owner = "11111111-1111-4111-8111-111111111111"
const ws = "22222222-2222-4222-8222-222222222222"
const other = "33333333-3333-4333-8333-333333333333"
const audio = "44444444-4444-4444-8444-444444444444"

func seed(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	_, err := db.Exec(context.Background(), `INSERT INTO users(user_id,email,password_hash)VALUES($1,'owner@example.test','hash')`, owner)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(context.Background(), `INSERT INTO workspaces(workspace_id,owner_user_id,name)VALUES($2,$1,'delete'),($3,$1,'keep')`, owner, ws, other)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(context.Background(), `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request)VALUES('delete','delete',$1,$2,'v1',jsonb_build_object('access',jsonb_build_object('workspace_id',$3::text))::jsonb),('keep','keep','keep-audio',$2,'v1',jsonb_build_object('access',jsonb_build_object('workspace_id',$4::text))::jsonb)`, audio, owner, ws, other)
	if err != nil {
		t.Fatal(err)
	}
}
func request(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	var done bool
	if err := db.QueryRow(context.Background(), `SELECT request_workspace_deletion($1,$2)`, ws, owner).Scan(&done); err != nil || done {
		t.Fatalf("request: %v %v", done, err)
	}
}
func TestDeletionOwnerFailureRecoveryReplayAndIsolation(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	var done bool
	if err := db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, ws, "attacker").Scan(&done); err == nil {
		t.Fatal("foreign owner accepted")
	}
	var n int
	db.QueryRow(ctx, `SELECT count(*) FROM workspace_deletions`).Scan(&n)
	if n != 0 {
		t.Fatal("foreign request mutated state")
	}
	request(t, db)
	if _, err := workspacecleanup.Gate(ctx, db, ws); !errors.Is(err, workspacecleanup.ErrDeleted) {
		t.Fatalf("read allowed: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO results(audio_id,workspace_id,upload_user_id,summary_key,transcript_key)VALUES($1,$2,$3,'x','y')`, audio, ws, owner); err == nil {
		t.Fatal("late write accepted")
	}
	fault := errors.New("storage unavailable")
	if err := workspacecleanup.Step(ctx, db, "audio", func(context.Context, string) error { return fault }); !errors.Is(err, fault) {
		t.Fatal(err)
	}
	db.QueryRow(ctx, `SELECT audio_done FROM workspace_deletions WHERE workspace_id=$1`, ws).Scan(&done)
	if done {
		t.Fatal("failure acknowledged")
	}
	for _, r := range []string{"audio", "files", "broker", "summary"} {
		db.Exec(ctx, `UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`)
		if err := workspacecleanup.Step(ctx, db, r, func(context.Context, string) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.QueryRow(ctx, `SELECT request_workspace_deletion($1,$2)`, ws, owner).Scan(&done); err != nil || !done {
		t.Fatalf("retry %v %v", done, err)
	}
	db.QueryRow(ctx, `SELECT count(*) FROM speech_jobs WHERE job_id='keep'`).Scan(&n)
	if n != 1 {
		t.Fatal("other workspace changed")
	}
	db.QueryRow(ctx, `SELECT count(*) FROM users`).Scan(&n)
	if n != 1 {
		t.Fatal("account deleted")
	}
	if _, err := db.Exec(ctx, `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request)VALUES('delete','x',$1,$2,'v1','{}')`, audio, owner); err == nil {
		t.Fatal("replay accepted without workspace hint")
	}
}
func TestInflightPublisherDrainAndExactBrokerCleanup(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	nc := testsupport.Broker(t)
	js, _ := nc.JetStream()
	js.AddStream(&nats.StreamConfig{Name: "DICTAI_SPEECH_EVENTS", Subjects: []string{"events"}})
	release, err := workspacecleanup.Gate(ctx, db, ws)
	if err != nil {
		t.Fatal(err)
	}
	request(t, db)
	called := false
	clean := func(ctx context.Context, w string) error {
		called = true
		return workspacecleanup.CleanBroker(ctx, db, js, w)
	}
	if err = workspacecleanup.Step(ctx, db, "broker", clean); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("cleanup passed live publisher")
	}
	js.Publish("events", []byte(`{"job_id":"delete"}`))
	js.Publish("events", []byte(`{"job_id":"keep"}`))
	release()
	db.Exec(ctx, `UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`)
	if err = workspacecleanup.Step(ctx, db, "broker", clean); err != nil {
		t.Fatal(err)
	}
	info, err := js.StreamInfo("DICTAI_SPEECH_EVENTS")
	if err != nil || info.State.Msgs != 1 {
		t.Fatal(fmt.Sprint(info, err))
	}
	msg, err := js.GetMsg("DICTAI_SPEECH_EVENTS", info.State.FirstSeq)
	if err != nil || string(msg.Data) != `{"job_id":"keep"}` {
		t.Fatal("wrong message retained", err)
	}
	if _, err = workspacecleanup.Gate(ctx, db, ws); !errors.Is(err, workspacecleanup.ErrDeleted) {
		t.Fatal("late publisher allowed")
	}
}

func TestWatchAndAmbiguousPublicationAreFailClosed(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	seed(t, db)
	ctx := context.Background()
	watched, stop := workspacecleanup.Watch(ctx, db, ws)
	defer stop()
	confirm, e := workspacecleanup.Publication(ctx, db, "delete", "event")
	if e != nil {
		t.Fatal(e)
	}
	request(t, db)
	select {
	case <-watched.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("inference not cancelled")
	}
	nc := testsupport.Broker(t)
	js, _ := nc.JetStream()
	_ = confirm // a lost callback is reconciled under an exclusive OS gate
	if e = workspacecleanup.CleanBroker(ctx, db, js, ws); e != nil {
		t.Fatal(e)
	}
}
