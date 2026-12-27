package application

import (
	"context"
	"errors"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

var (
	ErrRuntimeNotReady     = errors.New("speech runtime not ready")
	ErrRuntimeBusy         = errors.New("speech runtime busy")
	ErrInvalidAudio        = errors.New("invalid engine audio")
	ErrInvalidModelOutput  = errors.New("invalid model output")
	ErrModelFailure        = errors.New("speech model failure")
	ErrUnsupportedLanguage = errors.New("unsupported requested language")
)

// ASROptions permits only explicit ru/en or auto detection; Mixed enables the
// baseline multilingual decoding option, without inventing per-word languages.
type ASROptions struct {
	Language string `json:"language"`
	Mixed    bool   `json:"mixed"`
}

type ASRResult struct {
	Output            transcript.ASROutput
	State             domain.SpeechState
	RequestedLanguage string
	// Only actual auto detection on a window with speech. Empty for a forced
	// language or no-speech; never an echo of RequestedLanguage.
	DetectedLanguages []string
	Provenance        domain.EngineVersion
}

// ASR is the split engine input to transcript.Merge, not a complete job engine.
// Loading/readiness are infrastructure lifecycle concerns.
type ASR interface {
	Transcribe(context.Context, AudioInput, ASROptions) (ASRResult, error)
}
