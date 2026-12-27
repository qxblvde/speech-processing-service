package application

import (
	"context"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

type DiarizationResult struct {
	Turns      []transcript.SpeakerTurn
	State      domain.SpeechState
	Provenance domain.EngineVersion
}

// Diarization uses recording-global labels, never participant identity. Auto
// count only: no verified job-count input exists in this task's input contract.
// Arbitrary user/reference hints are deliberately not part of this port.
type Diarization interface {
	Diarize(context.Context, AudioInput) (DiarizationResult, error)
}
