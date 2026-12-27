package db

import (
	"context"
	"database/sql"
	"fmt"

	"audio-ingest-service/internal/domain"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type PostgresAnonymousSessionRepository struct {
	db *sql.DB
}

func NewPostgresAnonymousSessionRepository(db *sql.DB) *PostgresAnonymousSessionRepository {
	return &PostgresAnonymousSessionRepository{db: db}
}

func (r *PostgresAnonymousSessionRepository) GetByID(ctx context.Context, sessionID string) (*domain.AnonymousSession, error) {
	q := `SELECT s.session_id,s.audio_id,s.owner_user_id,
 CASE WHEN j.job_id IS NOT NULL AND s.expires_at<=clock_timestamp() THEN 'expired'
 WHEN j.state='completed' THEN 'ready' WHEN j.state IN ('failed','cancelled') THEN j.state ELSE s.status END,
 s.created_at,s.expires_at AT TIME ZONE current_setting('TimeZone'),COALESCE(j.processing_version,''),COALESCE(j.job_id,'')
 FROM anonymous_sessions s LEFT JOIN speech_uploads u ON u.session_id=s.session_id
 LEFT JOIN speech_jobs j ON j.job_id=u.job_id WHERE s.session_id=$1`
	var s domain.AnonymousSession
	err := r.db.QueryRowContext(ctx, q, sessionID).
		Scan(&s.SessionID, &s.AudioID, &s.OwnerUserID, &s.Status, &s.CreatedAt, &s.ExpiresAt, &s.ProcessingVersion, &s.JobID)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get session: %w", err)
	}
	return &s, nil
}

func (r *PostgresAnonymousSessionRepository) GetByAudioID(ctx context.Context, audioID string) (*domain.AnonymousSession, error) {
	q := `SELECT session_id, audio_id, owner_user_id, status, created_at, expires_at AT TIME ZONE current_setting('TimeZone')
		  FROM anonymous_sessions WHERE audio_id = $1`
	var s domain.AnonymousSession
	err := r.db.QueryRowContext(ctx, q, audioID).
		Scan(&s.SessionID, &s.AudioID, &s.OwnerUserID, &s.Status, &s.CreatedAt, &s.ExpiresAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get session by audio: %w", err)
	}
	return &s, nil
}

func (r *PostgresAnonymousSessionRepository) CleanupExpired(ctx context.Context) ([]string, error) {
	// Collect keys before marking expired
	q := `SELECT s.audio_id, sp.fragment_key
		  FROM anonymous_sessions s
		  LEFT JOIN anonymous_speakers sp ON sp.session_id = s.session_id
		  WHERE s.expires_at < NOW() AND s.status IN ('processing','ready')`
	rows, err := r.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query expired: %w", err)
	}
	defer rows.Close()

	keySet := map[string]struct{}{}
	for rows.Next() {
		var audioID string
		var fragmentKey sql.NullString
		if err := rows.Scan(&audioID, &fragmentKey); err != nil {
			return nil, fmt.Errorf("scan expired row: %w", err)
		}
		keySet[fmt.Sprintf("anonymous/%s.mp3", audioID)] = struct{}{}
		if fragmentKey.Valid {
			keySet[fragmentKey.String] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	_, err = r.db.ExecContext(ctx,
		`UPDATE anonymous_sessions SET status = 'expired'
		 WHERE expires_at < NOW() AND status IN ('processing','ready')`)
	if err != nil {
		return nil, fmt.Errorf("mark expired: %w", err)
	}

	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	return keys, nil
}
