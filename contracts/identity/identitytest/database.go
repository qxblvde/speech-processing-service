// Package identitytest provides disposable PostgreSQL fixtures for service tests.
// Callers register their existing pgx database/sql driver; this package adds no
// database driver to the runtime identity protocol module.
package identitytest

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func Database(t testing.TB, seedBeforeActivation ...func(*sql.DB)) *sql.DB {
	t.Helper()
	dsn := os.Getenv("DICTAI_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("DICTAI_TEST_DATABASE_URL required for disposable PostgreSQL tests")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	var nonce [12]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := "activation_test_" + hex.EncodeToString(nonce[:])
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := parsed.Query()
	q.Set("search_path", schema)
	parsed.RawQuery = q.Encode()
	db, err := sql.Open("pgx", parsed.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		_, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE")
		admin.Close()
		if err != nil {
			t.Error(err)
		}
	})
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "../../../infra/migrate-container/migrations")
	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	number := func(p string) int { n, _ := strconv.Atoi(strings.Split(filepath.Base(p), "_")[0]); return n }
	sort.Slice(files, func(i, j int) bool { return number(files[i]) < number(files[j]) })
	for _, path := range files {
		if number(path) > 23 {
			continue
		}
		if number(path) == 14 {
			for _, seed := range seedBeforeActivation {
				seed(db)
			}
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Match existing repository integration fixtures: vector models are unrelated
		// to activation. All lifecycle/challenge SQL remains the actual migrations.
		source := strings.ReplaceAll(string(b), "CREATE EXTENSION IF NOT EXISTS vector;", "")
		source = strings.ReplaceAll(source, "VECTOR(192)", "BYTEA")
		if _, err = db.Exec(source); err != nil {
			t.Fatalf("migration %s: %v", filepath.Base(path), err)
		}
	}
	return db
}
