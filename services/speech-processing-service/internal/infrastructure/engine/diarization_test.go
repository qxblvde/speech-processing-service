package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	audioprep "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/audio"
)

func TestDiarizationContracts(t *testing.T) {
	for _, mode := range []string{"normal", "invalid", "silence", "blocked", "crash"} {
		t.Run(mode, func(t *testing.T) {
			fake := helper(t, "diar-"+mode)
			config := fake.config
			config.ComputeType = "" // select the diarization default, not ASR int8
			d, err := NewDiarizer(config)
			if err != nil {
				t.Fatal(err)
			}
			d.command = fake.command
			defer d.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err = d.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if mode == "blocked" {
				active, stop := context.WithCancel(ctx)
				done := make(chan error, 1)
				go func() { _, err := d.Diarize(active, testInput()); done <- err }()
				until(t, d.InferenceActive)
				if _, err = d.Diarize(ctx, testInput()); !errors.Is(err, application.ErrRuntimeBusy) {
					t.Fatal(err)
				}
				stop()
				if err = <-done; !errors.Is(err, context.Canceled) || d.Alive() || d.Ready() {
					t.Fatalf("cancel %v", err)
				}
				return
			}
			result, err := d.Diarize(ctx, testInput())
			if mode == "invalid" {
				if !errors.Is(err, application.ErrInvalidModelOutput) {
					t.Fatal(err)
				}
				return
			}
			if mode == "crash" {
				if !errors.Is(err, application.ErrModelFailure) {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "silence" {
				if result.State != domain.NoSpeech || len(result.Turns) != 0 {
					t.Fatal(result)
				}
				return
			}
			if len(result.Turns) != 2 || result.Provenance.Revision != DiarizationRevision {
				t.Fatal(result)
			}
			if _, err = d.Diarize(ctx, testInput()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDiarizationRealModels(t *testing.T) {
	if os.Getenv("DICTAI_REAL_DIARIZATION") != "1" {
		t.Skip("opt-in pinned Community-1")
	}
	worker, err := filepath.Abs("../../../../speech-runtime/worker.py")
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDiarizer(Config{Python: os.Getenv("DICTAI_ASR_PYTHON"), Worker: worker, ModelDir: os.Getenv("DICTAI_DIARIZATION_MODEL"), Device: os.Getenv("DICTAI_SPEECH_DEVICE"), ComputeType: os.Getenv("DICTAI_DIARIZATION_COMPUTE_TYPE")})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	t.Logf("device=%s precision=%s concurrency=%d model_revision=%s", d.config.Device, d.config.ComputeType, d.config.Concurrency, DiarizationRevision)
	timeout := 45 * time.Minute
	if value := os.Getenv("DICTAI_DIARIZATION_TEST_TIMEOUT"); value != "" {
		timeout, err = time.ParseDuration(value)
		if err != nil || timeout <= 0 || timeout > 2*time.Hour {
			t.Fatal("test timeout must be positive and at most 2h")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	started := time.Now()
	if err = d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("load_seconds=%.6f", time.Since(started).Seconds())
	fixtures := os.Getenv("DICTAI_ASR_FIXTURES")
	normalizer, err := audioprep.NewNormalizer(audioprep.Config{TempDir: t.TempDir(), MaxBytes: 1 << 30, MaxDurationUS: 7_200_000_000, WindowUS: 900_000_000, OverlapUS: 30_000_000, MaxWindows: 9})
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		Fixture      string
		DurationUS   int64
		Seconds, RTF float64
		PeakRSS      int64
		Result       application.DiarizationResult
	}
	rows := []row{}
	run := func(name, path string) application.DiarizationResult {
		t.Helper()
		source, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		p, err := normalizer.Prepare(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		started := time.Now()
		t.Logf("starting fixture=%s duration_us=%d", name, p.Input.DurationUS)
		progressDone := make(chan struct{})
		progressJoined := make(chan struct{})
		go func() {
			defer close(progressJoined)
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-progressDone:
					return
				case <-ticker.C:
					t.Logf("pending fixture=%s elapsed=%s native_inference_active=%v", name, time.Since(started).Round(time.Second), d.InferenceActive())
				}
			}
		}()
		result, err := d.Diarize(ctx, p.Input)
		close(progressDone)
		<-progressJoined
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		seconds := time.Since(started).Seconds()
		ids := map[string]bool{}
		for _, turn := range result.Turns {
			ids[turn.RawSpeakerID] = true
		}
		t.Logf("fixture=%s duration_us=%d seconds=%.6f rtf=%.6f peak_rss=%d turns=%d speakers=%d", name, p.Input.DurationUS, seconds, seconds/(float64(p.Input.DurationUS)/1e6), d.PeakRSSBytes(), len(result.Turns), len(ids))
		rows = append(rows, row{Fixture: name, DurationUS: p.Input.DurationUS, Seconds: seconds, RTF: seconds / (float64(p.Input.DurationUS) / 1e6), PeakRSS: d.PeakRSSBytes(), Result: result})
		return result
	}
	// Same-audio actual ASR/diarization pairs go through the real merger.
	var asrRows []struct {
		Fixture string                `json:"fixture"`
		Result  application.ASRResult `json:"result"`
	}
	raw, err := os.ReadFile(os.Getenv("DICTAI_ASR_OUTPUT"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &asrRows); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"ru", "en", "mixed", "silence", "two_speakers", "three_speakers", "overlap", "returning_speaker"} {
		result := run(name, filepath.Join(fixtures, name+".wav"))
		if name == "silence" && result.State != domain.NoSpeech {
			t.Fatal("silence detected speech")
		}
		for _, asr := range asrRows {
			if asr.Fixture != name {
				continue
			}
			duration := rows[len(rows)-1].DurationUS
			canonical, err := transcript.Merge(transcript.Request{Transcript: domain.Transcript{SchemaVersion: domain.SchemaVersion, RecordingID: name, JobID: "diagnostic", ProcessingVersion: "cpu-v1", Access: domain.AccessContext{OwnerUserID: "diagnostic"}, DurationUS: duration, Engines: []domain.EngineVersion{asr.Result.Provenance, result.Provenance}}, ASR: &asr.Result.Output, Diarization: result.Turns})
			if err != nil {
				t.Fatalf("real pair %s: %v", name, err)
			}
			if err = canonical.Validate(); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Two-hour streaming source; one voice returns across ASR window boundaries.
	if diag := os.Getenv("DICTAI_DIARIZATION_DIAGNOSTICS"); diag != "" {
		var manifest struct{ Fixtures []struct{ ID, File string } }
		bytes, err := os.ReadFile(filepath.Join(diag, "manifest.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(bytes, &manifest); err != nil {
			t.Fatal(err)
		}
		for _, fixture := range manifest.Fixtures {
			run("annotated:"+fixture.ID, filepath.Join(diag, fixture.File))
		}
	}
	if os.Getenv("DICTAI_DIARIZATION_LONG") == "1" {
		clip, err := os.ReadFile(filepath.Join(fixtures, "en.wav"))
		if err != nil || len(clip) < 44 || string(clip[36:40]) != "data" {
			t.Fatalf("clip %v", err)
		}
		path := filepath.Join(t.TempDir(), "two-hour.wav")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		header := append([]byte(nil), clip[:44]...)
		size := uint32(7200 * 16000 * 2)
		binary.LittleEndian.PutUint32(header[4:8], size+36)
		binary.LittleEndian.PutUint32(header[40:44], size)
		if _, err = f.Write(header); err != nil {
			t.Fatal(err)
		}
		zero := make([]byte, 32000)
		for range 7200 {
			if _, err = f.Write(zero); err != nil {
				t.Fatal(err)
			}
		}
		for _, at := range []int64{883, 1800, 3600} {
			if _, err = f.WriteAt(clip[44:], 44+at*32000); err != nil {
				t.Fatal(err)
			}
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
		result := run("two-hour-sparse", path)
		ids := []string{}
		for _, at := range []int64{883, 1800, 3600} {
			label := "UNKNOWN"
			for _, turn := range result.Turns {
				if turn.StartUS < (at+4)*1e6 && turn.EndUS > at*1e6 {
					label = turn.RawSpeakerID
					break
				}
			}
			ids = append(ids, label)
		}
		t.Logf("diagnostic returning labels at 883/1800/3600s: %v", ids)
	}
	// Cancellation must enter a real segmentation forward, then join the process.
	path := filepath.Join(fixtures, "returning_speaker.wav")
	source, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	p, err := normalizer.Prepare(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	active, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { _, err := d.Diarize(active, p.Input); done <- err }()
	until(t, d.InferenceActive)
	started = time.Now()
	stop()
	if err = <-done; !errors.Is(err, context.Canceled) || d.Alive() || d.Ready() {
		t.Fatalf("active native cancel %v", err)
	}
	t.Logf("native_cancel_join_seconds=%.6f", time.Since(started).Seconds())
	if out := os.Getenv("DICTAI_DIARIZATION_OUTPUT"); out != "" {
		encoded, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(out, encoded, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
