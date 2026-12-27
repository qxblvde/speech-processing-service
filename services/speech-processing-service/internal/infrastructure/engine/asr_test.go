package engine

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	audioprep "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/audio"
)

func TestRuntimeHelper(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--" {
		return
	}
	mode := os.Args[len(os.Args)-1]
	diar := strings.HasPrefix(mode, "diar-")
	mode = strings.TrimPrefix(mode, "diar-")
	encode := func(v any) { _ = json.NewEncoder(os.Stdout).Encode(v) }
	if mode == "load-fail" {
		encode(map[string]string{"error": "model_failure"})
		os.Exit(0)
	}
	if mode == "loading" {
		time.Sleep(150 * time.Millisecond)
	}
	revision := ASRRevision
	if diar {
		revision = DiarizationRevision
	}
	encode(response{Event: "ready", Revision: revision})
	scan := bufio.NewScanner(os.Stdin)
	requests := 0
	for scan.Scan() {
		requests++
		if mode == "busy-once" && requests == 1 {
			encode(response{Error: "runtime_busy"})
			continue
		}
		if mode == "model-failure" {
			encode(response{Error: "model_failure"})
			os.Exit(1)
		}
		if mode == "blocked" {
			encode(response{Event: "inference_enter"})
			for {
				time.Sleep(time.Hour)
			}
		}
		if mode == "crash" {
			os.Exit(2)
		}
		if mode == "invalid-audio" {
			encode(response{Error: "invalid_audio"})
			continue
		}
		if mode == "silence" {
			encode(response{Event: "result", State: domain.NoSpeech, Segments: []wireSegment{}})
			continue
		}
		if diar {
			turns := []transcript.SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 800_000}, RawSpeakerID: "a"}, {Interval: domain.Interval{StartUS: 400_000, EndUS: 900_000}, RawSpeakerID: "b"}}
			if mode == "invalid" {
				turns[0].EndUS = 2_000_000
			}
			encode(response{Event: "result", State: domain.SpeechDetected, Turns: turns})
			continue
		}
		text := " Привет, world!"
		if mode == "untimed" {
			encode(response{Event: "result", State: domain.SpeechDetected, Languages: []string{"ru"}, Segments: []wireSegment{{
				StartUS: 0, EndUS: 1_000_000, Text: text, WordTiming: domain.WordTimingUnavailable,
				Words: []domain.Word{}, TextOffsets: []transcript.TextOffset{},
			}}})
			continue
		}
		if mode == "bad-offset" {
			text = "corrupted"
		}
		encode(response{Event: "result", State: domain.SpeechDetected, Languages: []string{"ru"}, Segments: []wireSegment{{StartUS: 0, EndUS: 1_000_000, Text: text, WordTiming: domain.WordTimingAvailable,
			Words: []domain.Word{{Interval: domain.Interval{StartUS: 0, EndUS: 500_000}, Text: " Привет,"}, {Interval: domain.Interval{StartUS: 500_000, EndUS: 1_000_000}, Text: " world!"}}, TextOffsets: []transcript.TextOffset{{StartByte: 0, EndByte: 14}, {StartByte: 14, EndByte: 21}}}}})
	}
	os.Exit(0)
}

func helper(t *testing.T, mode string) *ASR {
	t.Helper()
	a, err := NewASR(Config{Python: "unused", Worker: "unused", ModelDir: "unused"})
	if err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	a.command = func() *exec.Cmd { return exec.Command(executable, "-test.run=^TestRuntimeHelper$", "--", mode) }
	t.Cleanup(func() { _ = a.Close() })
	return a
}
func testInput() application.AudioInput {
	return application.AudioInput{Path: "managed", DurationUS: 1_000_000, SampleRate: 16000, Channels: 1, BitsPerSample: 16}
}
func until(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !predicate() {
		if time.Now().After(deadline) {
			t.Fatal("lifecycle timeout")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestASRLifecycleAndReuse(t *testing.T) {
	a := helper(t, "loading")
	if a.Ready() || a.Alive() {
		t.Fatal("unstarted runtime ready/alive")
	}
	result := make(chan error, 1)
	go func() { result <- a.Start(context.Background()) }()
	until(t, a.Alive)
	if a.Ready() {
		t.Fatal("ready before model load")
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	pid := a.proc.cmd.Process.Pid
	a.mu.Unlock()
	for range 2 {
		output, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
		if err != nil {
			t.Fatal(err)
		}
		if output.State != domain.SpeechDetected || output.Output.Segments[0].Text != " Привет, world!" || output.Provenance.Revision != ASRRevision {
			t.Fatalf("bad result: %+v", output)
		}
		if err := a.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	a.mu.Lock()
	same := a.proc.cmd.Process.Pid == pid
	a.mu.Unlock()
	if !same {
		t.Fatal("model reloaded per recording")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if a.Ready() || a.Alive() {
		t.Fatal("closed runtime ready/alive")
	}
}

func TestASRUnavailableWordTimingSurvivesAdapterAndCanonicalMerge(t *testing.T) {
	a := helper(t, "untimed")
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		output, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
		if err != nil {
			t.Fatal(err)
		}
		merged, err := transcript.Merge(transcript.Request{
			Transcript: domain.Transcript{
				SchemaVersion: domain.SchemaVersion, RecordingID: "recording", JobID: "job",
				ProcessingVersion: "alignment-regression", DurationUS: 1_000_000,
				Access:  domain.AccessContext{OwnerUserID: "owner"},
				Engines: []domain.EngineVersion{output.Provenance, {Role: "diarization", Name: "fixture", Model: "fixture", Revision: "fixture"}},
			},
			ASR:         &output.Output,
			Diarization: []transcript.SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 1_000_000}, RawSpeakerID: "a"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := merged.Validate(); err != nil {
			t.Fatal(err)
		}
		if len(merged.Segments) != 1 {
			t.Fatalf("lost phrase: %+v", merged.Segments)
		}
		s := merged.Segments[0]
		if s.Text != " Привет, world!" || s.StartUS != 0 || s.EndUS != 1_000_000 ||
			s.WordTiming != domain.WordTimingUnavailable || s.Words == nil || len(s.Words) != 0 || s.SpeakerID != "speaker_1" {
			t.Fatalf("untimed phrase changed or invented words: %+v", s)
		}
		if !a.Ready() {
			t.Fatal("valid untimed result stopped the model")
		}
	}
}

func TestASRActiveCancellationAndConcurrency(t *testing.T) {
	a := helper(t, "blocked")
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := a.Transcribe(ctx, testInput(), application.ASROptions{}); done <- err }()
	until(t, a.InferenceActive)
	if _, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{}); !errors.Is(err, application.ErrRuntimeBusy) {
		t.Fatal(err)
	}
	a.mu.Lock()
	p := a.proc
	a.mu.Unlock()
	started := time.Now()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("cancellation too slow")
	}
	select {
	case <-p.done:
	default:
		t.Fatal("native runtime not joined")
	}
	if _, err := os.Stat(p.scratch); !os.IsNotExist(err) {
		t.Fatalf("runtime scratch survived cancellation: %v", err)
	}
	if a.Ready() || a.Alive() || a.InferenceActive() {
		t.Fatal("cancelled runtime reused")
	}
	if _, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{}); !errors.Is(err, application.ErrRuntimeNotReady) {
		t.Fatal(err)
	}
}

func TestASRFailures(t *testing.T) {
	for _, tc := range []struct {
		mode  string
		want  error
		ready bool
	}{{"bad-offset", application.ErrInvalidModelOutput, false}, {"crash", application.ErrModelFailure, false}, {"invalid-audio", application.ErrInvalidAudio, true}} {
		t.Run(tc.mode, func(t *testing.T) {
			a := helper(t, tc.mode)
			if err := a.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			_, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
			if !errors.Is(err, tc.want) || a.Ready() != tc.ready {
				t.Fatalf("%v ready=%v", err, a.Ready())
			}
		})
	}
	a := helper(t, "load-fail")
	if err := a.Start(context.Background()); !errors.Is(err, application.ErrModelFailure) || a.Ready() {
		t.Fatal(err)
	}
	a = helper(t, "silence")
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	output, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
	if err != nil || output.State != domain.NoSpeech {
		t.Fatalf("%+v %v", output, err)
	}
	if _, err = a.Transcribe(context.Background(), testInput(), application.ASROptions{Language: "de"}); !errors.Is(err, application.ErrUnsupportedLanguage) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = a.Transcribe(ctx, testInput(), application.ASROptions{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestASRCloseDuringInference(t *testing.T) {
	a := helper(t, "blocked")
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := a.Transcribe(context.Background(), testInput(), application.ASROptions{})
		if err == nil {
			t.Error("Close succeeded inference")
		}
	}()
	until(t, a.InferenceActive)
	_ = a.Close()
	wg.Wait()
	if a.Alive() {
		t.Fatal("process survived Close")
	}
}

func TestASRRealModels(t *testing.T) {
	if os.Getenv("DICTAI_REAL_ASR") != "1" {
		t.Skip("opt-in real pinned model; see runtime README")
	}
	python := os.Getenv("DICTAI_ASR_PYTHON")
	model := os.Getenv("DICTAI_ASR_MODEL")
	fixtures := os.Getenv("DICTAI_ASR_FIXTURES")
	worker, err := filepath.Abs("../../../../speech-runtime/worker.py")
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewASR(Config{Python: python, Worker: worker, ModelDir: model, Device: os.Getenv("DICTAI_SPEECH_DEVICE"), ComputeType: os.Getenv("DICTAI_ASR_COMPUTE_TYPE")})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	t.Logf("device=%s precision=%s concurrency=%d model_revision=%s", a.config.Device, a.config.ComputeType, a.config.Concurrency, ASRRevision)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	started := time.Now()
	if err = a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("model_load_seconds=%.6f", time.Since(started).Seconds())
	type fixture struct {
		ID, File, Language string
		DurationSeconds    float64 `json:"duration_seconds"`
	}
	var manifest struct{ Fixtures []fixture }
	data, err := os.ReadFile(filepath.Join(fixtures, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	results := []map[string]any{}
	var englishWords []string
	normalizer, err := audioprep.NewNormalizer(audioprep.Config{TempDir: t.TempDir(), MaxBytes: 1 << 30, MaxDurationUS: 7_200_000_000, WindowUS: 900_000_000, OverlapUS: 30_000_000, MaxWindows: 9})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range manifest.Fixtures {
		if f.ID != "ru" && f.ID != "en" && f.ID != "mixed" && f.ID != "silence" {
			continue
		}
		source, err := os.Open(filepath.Join(fixtures, f.File))
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := normalizer.Prepare(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		input := prepared.Input
		options := application.ASROptions{Language: f.Language}
		if f.Language != "ru" && f.Language != "en" {
			options.Language = ""
		}
		options.Mixed = f.Language == "mixed"
		started = time.Now()
		output, err := a.Transcribe(ctx, input, options)
		if err != nil {
			t.Fatalf("%s: %v", f.ID, err)
		}
		elapsed := time.Since(started).Seconds()
		if output.RequestedLanguage != options.Language {
			t.Fatal("requested language lost")
		}
		if options.Language != "" || output.State == domain.NoSpeech {
			if len(output.DetectedLanguages) != 0 {
				t.Fatalf("invented detected language: %+v", output.DetectedLanguages)
			}
		} else if len(output.DetectedLanguages) == 0 {
			t.Fatal("missing actual auto-detected language")
		}
		t.Logf("fixture=%s state=%s segments=%d seconds=%.6f rtf=%.6f", f.ID, output.State, len(output.Output.Segments), elapsed, elapsed/f.DurationSeconds)
		t.Logf("worker_lifetime_peak_rss_bytes=%d", a.PeakRSSBytes())
		results = append(results, map[string]any{"fixture": f.ID, "seconds": elapsed, "rtf": elapsed / f.DurationSeconds, "peak_rss_bytes": a.PeakRSSBytes(), "result": output})
		if f.ID == "en" {
			for _, s := range output.Output.Segments {
				for _, w := range s.Words {
					englishWords = append(englishWords, w.Text)
				}
			}
		}
		if err = prepared.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(input.Path); !os.IsNotExist(err) {
			t.Fatalf("prepared file survived Close: %v", err)
		}
	}
	if len(results) != 4 {
		t.Fatalf("expected four real fixtures got %d", len(results))
	}
	// Stream-generate 910 seconds with one utterance straddling the 885s
	// ownership boundary. This is sparse synthetic evidence, not long-speech RTF.
	clip, err := os.ReadFile(filepath.Join(fixtures, "en.wav"))
	if err != nil {
		t.Fatal(err)
	}
	if len(clip) < 44 || string(clip[36:40]) != "data" {
		t.Fatal("unexpected controlled PCM fixture")
	}
	boundaryPath := filepath.Join(t.TempDir(), "boundary.wav")
	boundary, err := os.Create(boundaryPath)
	if err != nil {
		t.Fatal(err)
	}
	header := append([]byte(nil), clip[:44]...)
	dataSize := uint32(910 * 16000 * 2)
	binary.LittleEndian.PutUint32(header[4:8], dataSize+36)
	binary.LittleEndian.PutUint32(header[40:44], dataSize)
	if _, err = boundary.Write(header); err != nil {
		t.Fatal(err)
	}
	zeros := make([]byte, 32000)
	for range 910 {
		if _, err = boundary.Write(zeros); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = boundary.WriteAt(clip[44:], 44+883*32000); err != nil {
		t.Fatal(err)
	}
	if err = boundary.Close(); err != nil {
		t.Fatal(err)
	}
	boundarySource, err := os.Open(boundaryPath)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := normalizer.Prepare(ctx, boundarySource)
	if err != nil {
		t.Fatal(err)
	}
	started = time.Now()
	boundaryOutput, err := a.Transcribe(ctx, prepared.Input, application.ASROptions{Language: "en"})
	if err != nil {
		t.Fatal(err)
	}
	boundarySeconds := time.Since(started).Seconds()
	var boundaryWords []string
	var previousEnd int64
	for _, s := range boundaryOutput.Output.Segments {
		for _, w := range s.Words {
			boundaryWords = append(boundaryWords, w.Text)
			if w.StartUS < previousEnd {
				t.Fatalf("boundary duplicate/overlapping word: %+v", w)
			}
			previousEnd = w.EndUS
			if w.StartUS < 882_000_000 || w.EndUS > 889_000_000 {
				t.Fatalf("boundary word origin: %+v", w)
			}
		}
	}
	if len(boundaryWords) != len(englishWords) {
		t.Fatalf("real boundary changed word count: %q vs %q", boundaryWords, englishWords)
	}
	if strings.Join(boundaryWords, "") != strings.Join(englishWords, "") {
		t.Logf("diagnostic model lexical variation (raw preserved, scored by measure_asr.py): %q vs %q", boundaryWords, englishWords)
	}
	if err = prepared.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(boundaryPath)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	results = append(results, map[string]any{"fixture": "boundary", "seconds": boundarySeconds, "rtf": boundarySeconds / 910, "peak_rss_bytes": a.PeakRSSBytes(), "audio_sha256": fmt.Sprintf("%x", hash.Sum(nil)), "result": boundaryOutput})
	t.Logf("real_boundary_seconds=%.6f rtf=%.6f peak_rss_bytes=%d words=%d", boundarySeconds, boundarySeconds/910, a.PeakRSSBytes(), len(boundaryWords))
	// Same loaded native model must actually be in encode before cancellation.
	input := application.AudioInput{Path: filepath.Join(fixtures, "mixed.wav"), SampleRate: 16000, Channels: 1, BitsPerSample: 16}
	for _, f := range manifest.Fixtures {
		if f.ID == "mixed" {
			input.DurationUS = int64(f.DurationSeconds * 1e6)
		}
	}
	input.Windows = []application.AudioWindow{{EndUS: input.DurationUS, OverlapUS: 30_000_000}}
	active, cancelActive := context.WithCancel(ctx)
	defer cancelActive()
	done := make(chan error, 1)
	go func() { _, err := a.Transcribe(active, input, application.ASROptions{Mixed: true}); done <- err }()
	until(t, a.InferenceActive)
	started = time.Now()
	cancelActive()
	err = <-done
	if !errors.Is(err, context.Canceled) || a.Alive() || a.Ready() {
		t.Fatalf("active cancel: %v", err)
	}
	t.Logf("native_cancel_to_join_seconds=%.6f", time.Since(started).Seconds())
	if out := os.Getenv("DICTAI_ASR_OUTPUT"); out != "" {
		encoded, _ := json.MarshalIndent(results, "", "  ")
		if err = os.WriteFile(out, encoded, 0600); err != nil {
			t.Fatal(err)
		}
	}
	fmt.Fprint(os.Stdout, "real ASR Merge/canonical validation: PASS\n")
}
