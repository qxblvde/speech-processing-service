package delegation

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func (r *Registry) Tombstone(ctx context.Context, key string) (Source, error) {
	var s Source
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return s, err
	}
	defer tx.Rollback(ctx)
	err = tx.QueryRow(ctx, `UPDATE audio_source_versions SET tombstoned_at=COALESCE(tombstoned_at,clock_timestamp()) WHERE object_key=$1 RETURNING audio_id,owner_user_id,COALESCE(workspace_id,''),object_key,version_id,sha256,byte_size`, key).Scan(&s.AudioID, &s.OwnerID, &s.WorkspaceID, &s.Key, &s.Version, &s.SHA256, &s.Size)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrDenied
	}
	if err != nil {
		return s, err
	}
	if _, err = tx.Exec(ctx, `UPDATE audio_processing_grants SET revoked_at=COALESCE(revoked_at,clock_timestamp()) WHERE audio_id=$1`, s.AudioID); err != nil {
		return s, err
	}
	return s, tx.Commit(ctx)
}
func (r *Registry) ReadersClosed(ctx context.Context, audio string) (bool, error) {
	var active bool
	err := r.DB.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM audio_read_attempts a JOIN audio_processing_grants g USING(grant_id) WHERE g.audio_id=$1 AND a.ended_at IS NULL AND g.lease_until>clock_timestamp())`, audio).Scan(&active)
	return !active, err
}
func (r *Registry) DeletionResult(ctx context.Context, s Source, deleted bool) error {
	_, err := r.DB.Exec(ctx, `UPDATE audio_source_versions SET cleanup_error=NOT $3,deleted_at=CASE WHEN $3 THEN clock_timestamp() ELSE deleted_at END WHERE audio_id=$1 AND version_id=$2 AND tombstoned_at IS NOT NULL`, s.AudioID, s.Version, deleted)
	return err
}
func (r *Registry) PendingDeletes(ctx context.Context) ([]string, error) {
	rows, err := r.DB.Query(ctx, `SELECT object_key FROM audio_source_versions WHERE tombstoned_at IS NOT NULL AND deleted_at IS NULL ORDER BY created_at LIMIT 100`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// KnownObjectKeys includes both versioned and legacy rows. Orphan cleanup may
// remove only provider versions whose key is absent from both authorities.
func (r *Registry) KnownObjectKeys(ctx context.Context) (map[string]struct{}, error) {
	rows, err := r.DB.Query(ctx, `SELECT object_key FROM audio_source_versions UNION SELECT object_key FROM audio_read_grants`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	known := map[string]struct{}{}
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			return nil, err
		}
		known[key] = struct{}{}
	}
	return known, rows.Err()
}
