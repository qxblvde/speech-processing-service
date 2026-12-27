package engine

import (
	"context"
	"errors"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	"strings"
)

const DiarizationModel = "pyannote/speaker-diarization-community-1"
const DiarizationRevision = "3533c8cf8e369892e6b79ff1bf80f7b0286a54ee"

type Diarizer struct{ *runtime }

var _ application.Diarization = (*Diarizer)(nil)

func NewDiarizer(config Config) (*Diarizer, error) {
	var err error
	config, err = normalizeConfig(config, "diarization")
	if err != nil {
		return nil, err
	}
	return &Diarizer{runtime: &runtime{config: config, gate: make(chan struct{}, 1), kind: "diarization", revision: DiarizationRevision}}, nil
}

func (d *Diarizer) Diarize(ctx context.Context, input application.AudioInput) (application.DiarizationResult, error) {
	var empty application.DiarizationResult
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if !d.acquire() {
		return empty, application.ErrRuntimeBusy
	}
	defer d.release()
	if !d.Ready() {
		return empty, application.ErrRuntimeNotReady
	}
	d.mu.Lock()
	p := d.proc
	d.mu.Unlock()
	if p == nil {
		return empty, application.ErrRuntimeNotReady
	}
	r, err := d.exchange(ctx, p, map[string]any{"audio": input})
	if err != nil {
		if errors.Is(err, application.ErrModelFailure) || errors.Is(err, application.ErrInvalidModelOutput) {
			d.stop()
		}
		return empty, err
	}
	invalid := r.Event != "result" || (r.State != domain.SpeechDetected && r.State != domain.NoSpeech) || (r.State == domain.NoSpeech) != (len(r.Turns) == 0)
	for _, turn := range r.Turns {
		if turn.StartUS < 0 || turn.EndUS <= turn.StartUS || turn.EndUS > input.DurationUS || strings.TrimSpace(turn.RawSpeakerID) == "" || turn.Confidence != nil {
			invalid = true
		}
	}
	if invalid {
		d.stop()
		return empty, application.ErrInvalidModelOutput
	}
	name := "pyannote.audio/4.0.7;torch/2.11.0;" + d.config.Device
	if d.config.Device == "cuda" {
		name += "-" + d.config.ComputeType
	}
	return application.DiarizationResult{Turns: r.Turns, State: r.State, Provenance: domain.EngineVersion{Role: "diarization", Name: name, Model: DiarizationModel, Revision: DiarizationRevision}}, nil
}
