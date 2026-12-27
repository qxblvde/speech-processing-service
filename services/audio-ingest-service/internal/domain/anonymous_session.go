package domain

import "time"

type SessionStatus string

const (
	SessionStatusProcessing SessionStatus = "processing"
	SessionStatusReady      SessionStatus = "ready"
	SessionStatusConfirmed  SessionStatus = "confirmed"
	SessionStatusExpired    SessionStatus = "expired"
)

type AnonymousSession struct {
	SessionID         string
	AudioID           string
	OwnerUserID       string
	Status            SessionStatus
	CreatedAt         time.Time
	ExpiresAt         time.Time
	ProcessingVersion string
	JobID             string
}
