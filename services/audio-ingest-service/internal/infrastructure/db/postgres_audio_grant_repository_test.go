package db

import (
	"context"
	"errors"
	"testing"

	"audio-ingest-service/internal/application"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestAudioGrantPersistence(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r := NewPostgresAudioGrantRepository(db)
	ctx := context.Background()
	g := application.AudioGrant{AudioID: "ce27cb2a-f2e4-4f99-ac33-1a1eed738983", OwnerID: "owner", ObjectKey: "anonymous/audio.mp3", Callers: []string{"spiffe://dictai.local/service/speech-processing-service"}}
	mock.ExpectExec("INSERT INTO audio_read_grants").WithArgs(g.AudioID, g.OwnerID, "", g.ObjectKey, `["spiffe://dictai.local/service/speech-processing-service"]`).WillReturnResult(sqlmock.NewResult(0, 1))
	if err := r.Register(ctx, g); err != nil {
		t.Fatal(err)
	}
	columns := []string{"audio_id", "owner_user_id", "workspace_id", "object_key", "callers", "revoked"}
	mock.ExpectQuery("SELECT audio_id").WithArgs(g.AudioID).WillReturnRows(sqlmock.NewRows(columns).AddRow(g.AudioID, g.OwnerID, "", g.ObjectKey, `["spiffe://dictai.local/service/speech-processing-service"]`, false))
	got, err := r.Lookup(ctx, g.AudioID)
	if err != nil || got.OwnerID != g.OwnerID || got.Revoked || len(got.Callers) != 1 {
		t.Fatalf("lookup: %+v %v", got, err)
	}
	mock.ExpectExec("UPDATE audio_read_grants SET revoked_at=COALESCE").WithArgs(g.ObjectKey).WillReturnResult(sqlmock.NewResult(0, 1))
	if err := r.RevokeKey(ctx, g.ObjectKey); err != nil {
		t.Fatal(err)
	}
	mock.ExpectQuery("SELECT audio_id").WithArgs(g.AudioID).WillReturnRows(sqlmock.NewRows(columns).AddRow(g.AudioID, g.OwnerID, "", g.ObjectKey, `[]`, true))
	got, err = r.Lookup(ctx, g.AudioID)
	if err != nil || !got.Revoked {
		t.Fatalf("tombstone: %+v %v", got, err)
	}
	mock.ExpectQuery("SELECT audio_id").WithArgs("missing").WillReturnRows(sqlmock.NewRows(columns))
	got, err = r.Lookup(ctx, "missing")
	if err != nil || got != nil {
		t.Fatalf("missing: %+v %v", got, err)
	}
	for _, op := range []string{"read", "register", "revoke"} {
		failure := errors.New("database unavailable")
		switch op {
		case "read":
			mock.ExpectQuery("SELECT audio_id").WithArgs(g.AudioID).WillReturnError(failure)
			_, err = r.Lookup(ctx, g.AudioID)
		case "register":
			mock.ExpectExec("INSERT INTO audio_read_grants").WillReturnError(failure)
			err = r.Register(ctx, g)
		case "revoke":
			mock.ExpectExec("UPDATE audio_read_grants").WillReturnError(failure)
			err = r.RevokeKey(ctx, g.ObjectKey)
		}
		if !errors.Is(err, failure) {
			t.Fatalf("%s failed open: %v", op, err)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
