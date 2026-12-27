package workspacecleanup

import (
	"context"
	"testing"

	"github.com/DictAI/Microservices/contracts/speech/testsupport"
)

func TestAccountDeletionFencesAndPreservesForeignContent(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	ctx := context.Background()
	var owner, other, ownWS, keepWS, audio string
	if err := db.QueryRow(ctx, `SELECT gen_random_uuid()::text,gen_random_uuid()::text,gen_random_uuid()::text,gen_random_uuid()::text,gen_random_uuid()::text`).Scan(&owner, &other, &ownWS, &keepWS, &audio); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO users(user_id,email,password_hash) VALUES($1,'owner@example.test','hash'),($2,'other@example.test','hash')`, owner, other)
	exec(`INSERT INTO workspaces(workspace_id,owner_user_id,name) VALUES($1,$3,'own'),($2,$4,'foreign')`, ownWS, keepWS, owner, other)
	exec(`INSERT INTO participants(workspace_id,name,email) VALUES($1,'owner member','owner@example.test'),($1,'keep member','other@example.test')`, keepWS)
	exec(`INSERT INTO anonymous_sessions(audio_id,owner_user_id) VALUES($1,$2)`, audio, owner)
	exec(`INSERT INTO account_upload_objects(audio_id,owner_user_id,object_key)VALUES($1,$2,$3)`, audio, owner, "anonymous/"+audio+".mp3")
	var done bool
	if err := db.QueryRow(ctx, `SELECT request_account_deletion($1)`, owner).Scan(&done); err != nil || done {
		t.Fatal(done, err)
	}
	var active bool
	if err := db.QueryRow(ctx, `SELECT account_live($1)`, owner).Scan(&active); err != nil || active {
		t.Fatal("old identity active", active, err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO workspaces(owner_user_id,name)VALUES($1,'late')`, owner); err == nil {
		t.Fatal("late workspace accepted")
	}
	if _, err := db.Exec(ctx, `INSERT INTO anonymous_sessions(audio_id,owner_user_id)VALUES(gen_random_uuid(),$1)`, owner); err == nil {
		t.Fatal("late anonymous accepted")
	}
	if err := db.QueryRow(ctx, `SELECT finish_account_deletion($1)`, owner).Scan(&done); err != nil || done {
		t.Fatal("early success", done, err)
	}
	// Real workers call Step; actions here deliberately verify SQL protocol only.
	for _, resource := range []string{"audio", "files", "broker", "summary"} {
		if err := Step(ctx, db, resource, func(context.Context, string) error { return nil }); err != nil {
			t.Fatal(resource, err)
		}
	}
	if err := db.QueryRow(ctx, `SELECT finish_account_deletion($1)`, owner).Scan(&done); err != nil || !done {
		t.Fatal(done, err)
	}
	if err := db.QueryRow(ctx, `SELECT request_account_deletion($1)`, owner).Scan(&done); err != nil || !done {
		t.Fatal("retry", done, err)
	}
	for _, spec := range []struct {
		q    string
		want int
	}{
		{`SELECT count(*) FROM users`, 1},
		{`SELECT count(*) FROM workspaces`, 1},
		{`SELECT count(*) FROM participants`, 1},
		{`SELECT count(*) FROM anonymous_sessions`, 0},
		{`SELECT count(*) FROM account_upload_objects`, 0},
		{`SELECT count(*) FROM account_deletion_emails`, 0},
	} {
		var n int
		if err := db.QueryRow(ctx, spec.q).Scan(&n); err != nil || n != spec.want {
			t.Fatal(spec.q, n, err)
		}
	}
	// Re-registration owns a different ID; old tombstone never revives it.
	exec(`INSERT INTO users(email,password_hash)VALUES('owner@example.test','new hash')`)
}

func TestAccountRecipientCleanupWaitsForLiveIOAndRejectsStaleResolution(t *testing.T) {
	db := testsupport.WorkspaceDatabase(t)
	ctx := context.Background()
	var owner, foreign, ws string
	if err := db.QueryRow(ctx, `SELECT gen_random_uuid()::text,gen_random_uuid()::text,gen_random_uuid()::text`).Scan(&owner, &foreign, &ws); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO users(user_id,email,password_hash)VALUES($1,'owner@example.test','hash'),($2,'foreign@example.test','hash')`, owner, foreign)
	exec(`INSERT INTO workspaces(workspace_id,owner_user_id,name)VALUES($1,$2,'keep')`, ws, foreign)
	exec(`INSERT INTO participants(workspace_id,name,email)VALUES($1,'member','owner@example.test')`, ws)
	exec(`INSERT INTO notification_inbox(event_id,event_key,pipeline,payload_sha256,payload,owner_user_id,workspace_id,audio_id)VALUES('event','key','v2','hash','x',$1,$2,'audio')`, foreign, ws)
	exec(`INSERT INTO notification_deliveries(event_id,recipient)VALUES('event','owner@example.test')`)
	release, err := RecipientGate(ctx, db, "owner@example.test", false)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var done bool
	if err = db.QueryRow(ctx, `SELECT request_account_deletion($1)`, owner).Scan(&done); err != nil {
		t.Fatal(err)
	}
	if err = Step(ctx, db, "summary", func(context.Context, string) error { return nil }); err == nil {
		t.Fatal("active recipient IO was acknowledged")
	}
	var ack bool
	if err = db.QueryRow(ctx, `SELECT summary_done FROM workspace_deletions WHERE workspace_id=$1`, "account:"+owner).Scan(&ack); err != nil || ack {
		t.Fatal(ack, err)
	}
	release()
	exec(`UPDATE workspace_cleanup_retries SET next_attempt_at=clock_timestamp()`)
	if err = Step(ctx, db, "summary", func(context.Context, string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	// A stale HTTP participant snapshot cannot reinsert the erased recipient.
	exec(`INSERT INTO notification_deliveries(event_id,recipient)VALUES('event','owner@example.test')`)
	var n int
	if err = db.QueryRow(ctx, `SELECT count(*) FROM notification_deliveries`).Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if err = db.QueryRow(ctx, `SELECT count(*) FROM workspaces`).Scan(&n); err != nil || n != 1 {
		t.Fatal("foreign workspace", n, err)
	}
}
