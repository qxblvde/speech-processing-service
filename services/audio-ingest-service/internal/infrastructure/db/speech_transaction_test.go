package db

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"audio-ingest-service/internal/application"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSpeechTransactionStateAndOutboxCommitTogether(t *testing.T) {
	url := os.Getenv("DICTAI_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("DICTAI_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := pgx.Identifier{"ingest_outbox_" + uuid.NewString()}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(ctx, "DROP SCHEMA "+name+" CASCADE")
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(ctx, `CREATE TABLE results(result_id UUID,audio_id UUID,workspace_id UUID,upload_user_id UUID,summary_key TEXT,transcript_key TEXT,status TEXT,created_at TIMESTAMPTZ)`)
	if err != nil {
		t.Fatal(err)
	}
	_, file, _, _ := runtime.Caller(0)
	for _, migration := range []string{"7_speech_jobs.up.sql", "8_speech_delivery.up.sql"} {
		b, err := os.ReadFile(filepath.Join(filepath.Dir(file), "../../../../../infra/migrate-container/migrations", migration))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(ctx, string(b)); err != nil {
			t.Fatal(err)
		}
	}
	boundary := &SpeechTransactions{DB: db}
	failure := errors.New("fake publication preparation failed")
	for _, rollback := range []bool{true, false} {
		err = boundary.Within(ctx, func(tx application.SpeechTransaction) error {
			if err := tx.Exec(ctx, `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request)VALUES('job','dedup','audio','owner','v1','{}')`); err != nil {
				return err
			}
			if err := tx.Enqueue(ctx, application.DurableSpeechMessage{EventID: "event", JobID: "job", Payload: []byte(`{"subject":"speech.job.requested.v2"}`)}); err != nil {
				return err
			}
			if rollback {
				return failure
			}
			return nil
		})
		if rollback && !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if !rollback && err != nil {
			t.Fatal(err)
		}
		var jobs, outbox int
		if err = db.QueryRow(ctx, `SELECT (SELECT count(*) FROM speech_jobs),(SELECT count(*) FROM speech_outbox)`).Scan(&jobs, &outbox); err != nil {
			t.Fatal(err)
		}
		want := 1
		if rollback {
			want = 0
		}
		if jobs != want || outbox != want {
			t.Fatalf("torn transaction: jobs=%d outbox=%d", jobs, outbox)
		}
	}
}
