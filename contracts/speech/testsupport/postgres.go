// Package testsupport provides isolated schemas and synthetic canonical fixtures.
package testsupport

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	speech "github.com/DictAI/Microservices/contracts/speech"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Database(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("DICTAI_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("DICTAI_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{fmt.Sprintf("downstream_test_%d", time.Now().UnixNano())}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		_, e := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
		if e != nil {
			t.Error(e)
		}
	})
	if _, err = db.Exec(ctx, `CREATE TABLE results(result_id UUID DEFAULT gen_random_uuid(),audio_id UUID,upload_user_id UUID,workspace_id UUID,summary_key TEXT,transcript_key TEXT,status TEXT,created_at TIMESTAMPTZ);CREATE TABLE workspaces(workspace_id UUID,name TEXT);`); err != nil {
		t.Fatal(err)
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "../../..")
	for _, n := range []string{"7_speech_jobs.up.sql", "8_speech_delivery.up.sql", "9_speech_downstream.up.sql", "11_processing_grants.up.sql", "17_recording_title.up.sql"} {
		b, e := os.ReadFile(filepath.Join(root, "infra/migrate-container/migrations", n))
		if e != nil {
			t.Fatal(e)
		}
		if _, e = db.Exec(ctx, string(b)); e != nil {
			t.Fatal(e)
		}
	}
	return db
}
func Transcript(t testing.TB) speech.Transcript {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	b, err := os.ReadFile(filepath.Join(filepath.Dir(file), "../examples/anonymous.json"))
	if err != nil {
		t.Fatal(err)
	}
	v, err := speech.DecodeTranscript(b)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func Ready(t testing.TB, db *pgxpool.Pool, directory string, v speech.Transcript) (speech.Ready, []byte) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	hash := speech.Digest(b)
	name := hash + ".json"
	if err = os.WriteFile(filepath.Join(directory, name), b, 0600); err != nil {
		t.Fatal(err)
	}
	e := speech.Ready{Subject: speech.ReadySubject, EventID: speech.EventID(v.JobID, "ready"), JobID: v.JobID, AudioID: v.RecordingID, Version: v.ProcessingVersion, Access: v.Access, Correlation: speech.Correlation{TraceID: "trace-test", CausationID: "cause-test"}, Result: speech.ReadyResult{State: "ready", Artifact: speech.ArtifactRef{Kind: "canonical_transcript", StorageRef: "artifact://speech/" + name, SchemaVersion: speech.SchemaVersion, SHA256: hash, SizeBytes: int64(len(b))}, Preview: speech.Preview{State: v.State, Language: v.Language, Segments: len(v.Segments), Speakers: len(v.Speakers)}}}
	payload, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	request, _ := json.Marshal(map[string]any{"access": v.Access})
	ctx := context.Background()
	_, err = db.Exec(ctx, `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request,state,artifact,preview,processing_started_at,finished_at,audio_duration_us)
 VALUES($1,$1,$2,$3,$4,$5,'completed','{}','{}',clock_timestamp()-interval '2 seconds',clock_timestamp(),$6)`, v.JobID, v.RecordingID, v.Access.OwnerUserID, v.ProcessingVersion, request, v.DurationUS)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(ctx, `INSERT INTO speech_outbox(event_id,job_id,subject,payload,payload_sha256)VALUES($1,$2,$3,$4,$5)`, e.EventID, e.JobID, e.Subject, payload, speech.Digest(payload))
	if err != nil {
		t.Fatal(err)
	}
	return e, payload
}
