package application

import (
	"context"
	"io"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

type AudioRequest struct {
	RecordingID string
	OwnerUserID string
	WorkspaceID *string
}

// AudioSource owns access checks. The processing application must not bypass
// this port by constructing storage keys itself.
type AudioSource interface {
	Open(context.Context, AudioRequest) (io.ReadCloser, error)
}

type AudioWindow struct {
	Index     int
	StartUS   int64
	EndUS     int64
	OverlapUS int64
}

type AudioInput struct {
	Path          string
	DurationUS    int64
	SampleRate    int
	Channels      int
	BitsPerSample int
	Windows       []AudioWindow
}

type Engine interface {
	Process(context.Context, AudioInput) (domain.Transcript, error)
}

type Artifact struct {
	RecordingID string
	JobID       string
	Transcript  domain.Transcript
}

type ArtifactRef struct {
	URI      string
	SHA256   string
	SizeByte int64
}

type ArtifactStore interface {
	Put(context.Context, Artifact) (ArtifactRef, error)
}

type Completion struct {
	RecordingID string
	JobID       string
	Artifact    ArtifactRef
}

type CompletionPublisher interface {
	Publish(context.Context, Completion) error
}
