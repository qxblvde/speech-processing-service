package testsupport

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestSpeechMigrationRoundTrip(t *testing.T) {
	db := Database(t)
	_, file, _, _ := runtime.Caller(0)
	directory := filepath.Join(filepath.Dir(file), "../../../../infra/migrate-container/migrations")
	for _, name := range []string{"11_processing_grants.down.sql", "9_speech_downstream.down.sql", "8_speech_delivery.down.sql", "7_speech_jobs.down.sql", "7_speech_jobs.up.sql", "8_speech_delivery.up.sql", "9_speech_downstream.up.sql", "11_processing_grants.up.sql"} {
		b, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(context.Background(), string(b)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	var count int
	if err := db.QueryRow(context.Background(), `SELECT count(*) FROM results_with_speech_status`).Scan(&count); err != nil {
		t.Fatal(err)
	}
}
