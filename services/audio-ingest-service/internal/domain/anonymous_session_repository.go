package domain

import "context"

type AnonymousSessionRepository interface {
	GetByID(ctx context.Context, sessionID string) (*AnonymousSession, error)
	GetByAudioID(ctx context.Context, audioID string) (*AnonymousSession, error)

	// CleanupExpired marks expired sessions and returns their audio/fragment keys for MinIO cleanup.
	CleanupExpired(ctx context.Context) ([]string, error)
}
