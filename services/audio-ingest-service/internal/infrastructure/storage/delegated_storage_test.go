package storage

import (
	"context"
	"errors"
	"testing"

	"audio-ingest-service/internal/application"
)

type deleteStorage struct {
	application.Storage
	calls int
	err   error
}

func (s *deleteStorage) Delete(context.Context, string) error { s.calls++; return s.err }

type revokeRepository struct {
	application.AudioGrantRepository
	err     error
	revoked bool
}

func (r *revokeRepository) RevokeKey(context.Context, string) error {
	if r.err != nil {
		return r.err
	}
	r.revoked = true
	return nil
}
func TestDelegatedDeleteFailClosed(t *testing.T) {
	for _, mode := range []string{"success", "repository unavailable", "physical delete fails"} {
		t.Run(mode, func(t *testing.T) {
			r := &revokeRepository{}
			s := &deleteStorage{}
			if mode == "repository unavailable" {
				r.err = errors.New("DB unavailable")
			}
			if mode == "physical delete fails" {
				s.err = errors.New("storage down")
			}
			err := (&DelegatedStorage{Storage: s, Grants: r}).Delete(context.Background(), "anonymous/audio.mp3")
			if mode == "repository unavailable" {
				if err == nil || s.calls != 0 || r.revoked {
					t.Fatal("delete without durable tombstone")
				}
				return
			}
			if !r.revoked || s.calls != 1 {
				t.Fatal("source not revoked before delete")
			}
			if (err != nil) != (mode == "physical delete fails") {
				t.Fatal(err)
			}
		})
	}
}
