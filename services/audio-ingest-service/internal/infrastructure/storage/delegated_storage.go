package storage

import (
	"context"
	"errors"
	"time"

	"audio-ingest-service/internal/application"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
)

// DelegatedStorage tombstones authorization before deleting bytes. A failed
// physical delete cannot leave a logically deleted source readable via gRPC.
type DelegatedStorage struct {
	application.Storage
	Grants     application.AudioGrantRepository
	Versions   application.VersionedStorage
	Inventory  application.VersionInventory
	Processing *delegation.Registry
}

func (s *DelegatedStorage) Delete(ctx context.Context, key string) error {
	if s.Grants == nil {
		return errors.New("audio grants unavailable")
	}
	if err := s.Grants.RevokeKey(ctx, key); err != nil {
		return err
	}
	if s.Processing != nil && s.Versions != nil {
		source, err := s.Processing.Tombstone(ctx, key)
		if errors.Is(err, delegation.ErrDenied) {
			// Legacy rows have no version record. Preserve their existing
			// revoke-and-delete path until the in-flight migration is complete.
			return s.Storage.Delete(ctx, key)
		}
		if err != nil {
			return err
		}
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for {
			closed, e := s.Processing.ReadersClosed(ctx, source.AudioID)
			if e != nil {
				return e
			}
			if closed {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline.C:
				return errors.New("active readers not yet closed")
			case <-tick.C:
			}
		}
		err = s.Versions.DeleteVersion(ctx, source.Key, source.Version)
		if e := s.Processing.DeletionResult(ctx, source, err == nil); e != nil {
			return e
		}
		return err
	}
	return s.Storage.Delete(ctx, key)
}

// ReconcilePending removes versions that were already tombstoned but whose
// physical delete was interrupted. It is safe to call repeatedly: the source
// remains revoked/tombstoned until the exact version is confirmed deleted.
func (s *DelegatedStorage) ReconcilePending(ctx context.Context) error {
	if s.Processing == nil || s.Versions == nil {
		return nil
	}
	keys, err := s.Processing.PendingDeletes(ctx)
	if err != nil {
		return err
	}
	for _, key := range keys {
		source, err := s.Processing.Tombstone(ctx, key)
		if err != nil {
			return err
		}
		closed, err := s.Processing.ReadersClosed(ctx, source.AudioID)
		if err != nil {
			return err
		}
		if !closed {
			continue
		}
		deleted := s.Versions.DeleteVersion(ctx, source.Key, source.Version) == nil
		if err = s.Processing.DeletionResult(ctx, source, deleted); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileOrphans performs a bounded, age-gated provider inventory. Unknown
// keys are deleted only after the retention window; DB-known legacy keys stay.
func (s *DelegatedStorage) ReconcileOrphans(ctx context.Context) error {
	if s.Processing == nil || s.Versions == nil || s.Inventory == nil {
		return nil
	}
	known, err := s.Processing.KnownObjectKeys(ctx)
	if err != nil {
		return err
	}
	objects, err := s.Inventory.ListVersions(ctx, "")
	if err != nil {
		return err
	}
	cutoff := time.Now().Add(-24 * time.Hour)
	for _, object := range objects {
		if _, ok := known[object.Key]; ok || object.Modified.IsZero() || object.Modified.After(cutoff) {
			continue
		}
		if err = s.Versions.DeleteVersion(ctx, object.Key, object.Version); err != nil {
			return err
		}
	}
	return nil
}
