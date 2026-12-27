package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
)

func TestRuntimePlacementConfig(t *testing.T) {
	base := map[string]string{"SPEECH_PYTHON": "python", "SPEECH_WORKER": "worker.py", "SPEECH_ASR_MODEL_DIR": "asr", "SPEECH_DIARIZATION_MODEL_DIR": "diar"}
	getenv := func(key string) string { return base[key] }
	cpu, err := ConfigFromEnv(getenv, "asr")
	if err != nil || cpu.Device != "cpu" || cpu.ComputeType != "int8" || cpu.Threads != 4 || cpu.Concurrency != 1 {
		t.Fatalf("CPU defaults: %+v %v", cpu, err)
	}
	base["SPEECH_DEVICE"] = "cuda"
	gpu, err := ConfigFromEnv(getenv, "asr")
	if err != nil || gpu.ComputeType != "float16" {
		t.Fatalf("CUDA default: %+v %v", gpu, err)
	}
	base["SPEECH_ASR_COMPUTE_TYPE"] = "int8_float16"
	gpu, err = ConfigFromEnv(getenv, "asr")
	if err != nil || gpu.ComputeType != "int8_float16" {
		t.Fatalf("CUDA int8_float16: %+v %v", gpu, err)
	}
	diar, err := ConfigFromEnv(getenv, "diarization")
	if err != nil || diar.ComputeType != "float32" {
		t.Fatalf("diarization precision: %+v %v", diar, err)
	}
	for _, tc := range []struct{ key, value string }{
		{"SPEECH_DEVICE", "auto"}, {"SPEECH_DEVICE", "mps"}, {"SPEECH_CONCURRENCY", "2"}, {"SPEECH_CONCURRENCY", "0"}, {"SPEECH_THREADS", "17"}, {"SPEECH_THREADS", "nan"}, {"SPEECH_GPU_MIN_FREE_MIB", "-1"}, {"SPEECH_DIARIZATION_COMPUTE_TYPE", "float16"},
	} {
		t.Run(tc.key+tc.value, func(t *testing.T) {
			old := base[tc.key]
			base[tc.key] = tc.value
			defer func() { base[tc.key] = old }()
			if _, err := ConfigFromEnv(getenv, "diarization"); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
	if !errors.Is(runtimeError("runtime_busy"), application.ErrRuntimeBusy) {
		t.Fatal("VRAM admission must be retryable contention")
	}
}

func TestGPUAdmissionRetryAndModelFailureRecovery(t *testing.T) {
	for _, mode := range []string{"busy-once", "model-failure"} {
		t.Run(mode, func(t *testing.T) {
			a := helper(t, mode)
			a.config.Device, a.config.ComputeType = "cuda", "float16"
			if err := a.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			_, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
			if mode == "busy-once" {
				if !errors.Is(err, application.ErrRuntimeBusy) || !a.Ready() {
					t.Fatalf("admission must preserve loaded worker: %v ready=%v", err, a.Ready())
				}
				output, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
				if err != nil || output.Provenance.Name != "faster-whisper/1.2.1;ctranslate2/4.8.3;cuda-float16" {
					t.Fatalf("retry must preserve CUDA precision: %+v %v", output, err)
				}
				return
			}
			if !errors.Is(err, application.ErrModelFailure) || a.Ready() || a.Alive() {
				t.Fatalf("OOM/model failure must terminate worker: %v ready=%v", err, a.Ready())
			}
			// The existing supervisor may restart the same device, never CPU fallback.
			if err := a.Start(context.Background()); err != nil || !a.Ready() || a.config.Device != "cuda" {
				t.Fatalf("restart lost device: %v", err)
			}
		})
	}
}
