package testsupport

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// WorkspaceDatabase applies production tables/migrations in an isolated schema.
// VECTOR is replaced by BYTEA solely because this test never reads embeddings
// and a stock PostgreSQL installation does not ship the pgvector extension.
func WorkspaceDatabase(t testing.TB) *pgxpool.Pool {
	t.Helper()
	t.Setenv("WORKSPACE_COORDINATION_DIR", t.TempDir())
	t.Setenv("AUDIO_UPLOAD_SCRATCH_DIR", t.TempDir())
	dsn := os.Getenv("DICTAI_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("DICTAI_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{fmt.Sprintf("workspace_delete_%d", time.Now().UnixNano())}.Sanitize()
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
		_, e := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
		if e != nil {
			t.Error(e)
		}
	})
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "../../../infra/migrate-container/migrations")
	for _, name := range []string{"1_initial", "2_voice_profile_upsert", "3_voice_profile_library", "4_anonymous_sessions", "5_results_status", "6_audio_read_grants", "7_speech_jobs", "8_speech_delivery", "9_speech_downstream", "10_upload_notifications", "11_processing_grants", "12_workspace_deletion", "13_account_deletion", "14_email_activation"} {
		b, e := os.ReadFile(filepath.Join(root, name+".up.sql"))
		if e != nil {
			t.Fatal(e)
		}
		source := strings.ReplaceAll(string(b), "CREATE EXTENSION IF NOT EXISTS vector;", "")
		source = strings.ReplaceAll(source, "VECTOR(192)", "BYTEA")
		if _, e = db.Exec(ctx, source); e != nil {
			t.Fatalf("%s: %v", name, e)
		}
	}
	return db
}
