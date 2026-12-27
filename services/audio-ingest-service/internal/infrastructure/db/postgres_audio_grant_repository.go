package db

import (
	"context"
	"database/sql"
	"encoding/json"

	"audio-ingest-service/internal/application"
)

type PostgresAudioGrantRepository struct{ db *sql.DB }

func NewPostgresAudioGrantRepository(db *sql.DB) *PostgresAudioGrantRepository {
	return &PostgresAudioGrantRepository{db: db}
}

func (r *PostgresAudioGrantRepository) Register(ctx context.Context, g application.AudioGrant) error {
	callers, err := json.Marshal(g.Callers)
	if err != nil {
		return err
	}
	// No upsert: a tombstoned source can never be reactivated or rebound.
	_, err = r.db.ExecContext(ctx, `INSERT INTO audio_read_grants (audio_id, owner_user_id, workspace_id, object_key, callers) VALUES ($1,$2,NULLIF($3,'')::uuid,$4,$5::jsonb)`, g.AudioID, g.OwnerID, g.WorkspaceID, g.ObjectKey, string(callers))
	return err
}
func (r *PostgresAudioGrantRepository) Lookup(ctx context.Context, audioID string) (*application.AudioGrant, error) {
	var g application.AudioGrant
	var callers []byte
	err := r.db.QueryRowContext(ctx, `SELECT audio_id, owner_user_id, COALESCE(workspace_id::text,''), object_key, callers, revoked_at IS NOT NULL FROM audio_read_grants WHERE audio_id=$1`, audioID).Scan(&g.AudioID, &g.OwnerID, &g.WorkspaceID, &g.ObjectKey, &callers, &g.Revoked)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(callers, &g.Callers); err != nil {
		return nil, err
	}
	return &g, nil
}
func (r *PostgresAudioGrantRepository) RevokeKey(ctx context.Context, key string) error {
	_, err := r.db.ExecContext(ctx, `UPDATE audio_read_grants SET revoked_at=COALESCE(revoked_at,NOW()) WHERE object_key=$1`, key)
	return err
}
