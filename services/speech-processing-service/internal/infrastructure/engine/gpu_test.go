package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	audioprep "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/audio"
)

// This is hardware evidence only when explicitly run on an NVIDIA host with
// both immutable models and the existing .04 en.wav fixture provisioned offline.
func TestGPUResidentModelsSmoke(t *testing.T) {
	if os.Getenv("DICTAI_REAL_GPU") != "1" {
		t.Skip("opt-in NVIDIA CUDA 12.8; see infra/speech-gpu.md")
	}
	worker, err := filepath.Abs("../../../../speech-runtime/worker.py")
	if err != nil {
		t.Fatal(err)
	}
	asr, err := NewASR(Config{Python: os.Getenv("DICTAI_ASR_PYTHON"), Worker: worker, ModelDir: os.Getenv("DICTAI_ASR_MODEL"), Device: "cuda", ComputeType: os.Getenv("DICTAI_ASR_COMPUTE_TYPE")})
	if err != nil {
		t.Fatal(err)
	}
	defer asr.Close()
	diar, err := NewDiarizer(Config{Python: os.Getenv("DICTAI_ASR_PYTHON"), Worker: worker, ModelDir: os.Getenv("DICTAI_DIARIZATION_MODEL"), Device: "cuda", ComputeType: "float32"})
	if err != nil {
		t.Fatal(err)
	}
	defer diar.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	if err := asr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := diar.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if !asr.Ready() || !diar.Ready() {
		t.Fatal("both models must fit and be ready together")
	}
	normalizer, err := audioprep.NewNormalizer(audioprep.Config{TempDir: t.TempDir(), MaxBytes: 1 << 30, MaxDurationUS: 7_200_000_000, WindowUS: 900_000_000, OverlapUS: 30_000_000, MaxWindows: 9})
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(filepath.Join(os.Getenv("DICTAI_ASR_FIXTURES"), "en.wav"))
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := normalizer.Prepare(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	started := time.Now()
	words, err := asr.Transcribe(ctx, prepared.Input, application.ASROptions{Language: "en"})
	if err != nil {
		t.Fatal(err)
	}
	turns, err := diar.Diarize(ctx, prepared.Input)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := transcript.Merge(transcript.Request{Transcript: domain.Transcript{SchemaVersion: domain.SchemaVersion, RecordingID: "gpu-smoke", JobID: "gpu-smoke", ProcessingVersion: "gpu-smoke-v1", Access: domain.AccessContext{OwnerUserID: "diagnostic"}, DurationUS: prepared.Input.DurationUS, Engines: []domain.EngineVersion{words.Provenance, turns.Provenance}}, ASR: &words.Output, Diarization: turns.Turns})
	if err != nil {
		t.Fatal(err)
	}
	if err := canonical.Validate(); err != nil || canonical.State != domain.SpeechDetected || len(turns.Turns) == 0 {
		t.Fatalf("expected real speech through both GPU models: state=%s turns=%d err=%v", canonical.State, len(turns.Turns), err)
	}
	t.Logf("device=cuda asr_precision=%s diar_precision=float32 concurrency=1 seconds=%.6f asr_revision=%s diarization_revision=%s", asr.config.ComputeType, time.Since(started).Seconds(), ASRRevision, DiarizationRevision)
}
