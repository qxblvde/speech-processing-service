// Package testsupport contains isolated integration-test fixtures only.
package testsupport

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Database(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DICTAI_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("DICTAI_TEST_DATABASE_URL required for PostgreSQL integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "speech_test_" + uuid.NewString()
	ident := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = ident
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		cleanup, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		_, err := admin.Exec(cleanup, "DROP SCHEMA "+ident+" CASCADE")
		admin.Close()
		if err != nil {
			t.Errorf("cleanup own schema: %v", err)
		}
	})
	_, err = pool.Exec(ctx, `CREATE TABLE results(result_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),audio_id UUID NOT NULL,workspace_id UUID NOT NULL,upload_user_id UUID NOT NULL,summary_key TEXT NOT NULL DEFAULT '',transcript_key TEXT NOT NULL DEFAULT '',status TEXT NOT NULL DEFAULT 'pending',created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp());`)
	if err != nil {
		t.Fatal(err)
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "../../../.."))
	for _, name := range []string{"7_speech_jobs.up.sql", "8_speech_delivery.up.sql", "9_speech_downstream.up.sql", "11_processing_grants.up.sql"} {
		path := filepath.Join(root, "infra/migrate-container/migrations", name)
		b, err := os.ReadFile(path)
		if os.IsNotExist(err) && name == "8_speech_delivery.up.sql" {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err = pool.Exec(ctx, string(b)); err != nil {
			t.Fatalf("migration %s: %v", name, err)
		}
	}
	return pool
}
