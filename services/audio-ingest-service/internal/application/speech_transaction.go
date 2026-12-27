package application

import "context"

// DurableSpeechMessage must already satisfy the versioned job-request schema.
// The boundary is reusable by .16; existing upload paths are not switched here.
type DurableSpeechMessage struct {
	EventID string
	JobID   string
	Payload []byte
}
type SpeechTransaction interface {
	Exec(context.Context, string, ...any) error
	Enqueue(context.Context, DurableSpeechMessage) error
}
type SpeechTransactionBoundary interface {
	Within(context.Context, func(SpeechTransaction) error) error
}
