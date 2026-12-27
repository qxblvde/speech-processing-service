// Package engine supervises a private local CPU runtime. It has no network API.
package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

const ASRModel = "dropbox-dash/faster-whisper-large-v3-turbo"
const ASRRevision = "0a363e9161cbc7ed1431c9597a8ceaf0c4f78fcf"

type Config struct {
	Python, Worker, ModelDir         string
	Device, ComputeType              string
	Threads, Concurrency, MinFreeMiB int
}

func normalizeConfig(config Config, kind string) (Config, error) {
	if config.Python == "" || config.Worker == "" || config.ModelDir == "" {
		return config, errors.New("python, worker and verified model directory required")
	}
	if config.Device == "" {
		config.Device = "cpu"
	}
	if config.ComputeType == "" {
		config.ComputeType = "int8"
		if config.Device == "cuda" {
			config.ComputeType = "float16"
		}
		if kind == "diarization" {
			config.ComputeType = "float32"
		}
	}
	if config.Threads == 0 {
		config.Threads = 4
	}
	if config.Concurrency == 0 {
		config.Concurrency = 1
	}
	if config.MinFreeMiB == 0 {
		config.MinFreeMiB = 1024
	}
	validPrecision := config.Device == "cpu" && config.ComputeType == "int8" || config.Device == "cuda" && (config.ComputeType == "float16" || config.ComputeType == "int8_float16" || config.ComputeType == "float32")
	if kind == "diarization" {
		validPrecision = config.ComputeType == "float32"
	}
	if (config.Device != "cpu" && config.Device != "cuda") || !validPrecision || config.Threads < 1 || config.Threads > 16 || config.Concurrency != 1 || config.MinFreeMiB < 1 {
		return config, errors.New("unsupported runtime device, precision or limits")
	}
	return config, nil
}

type process struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	scan    *bufio.Scanner
	done    chan struct{}
	scratch string
}

type ASR struct{ *runtime }

type runtime struct {
	kind, revision string
	config         Config
	gate           chan struct{}
	mu             sync.Mutex
	proc           *process
	ready          bool
	closed         bool
	inference      atomic.Bool
	peakRSS        atomic.Int64
	command        func() *exec.Cmd // private process seam for supervised protocol tests
}

var _ application.ASR = (*ASR)(nil)

func NewASR(config Config) (*ASR, error) {
	var err error
	config, err = normalizeConfig(config, "asr")
	if err != nil {
		return nil, err
	}
	return &ASR{runtime: &runtime{config: config, gate: make(chan struct{}, 1), kind: "asr", revision: ASRRevision}}, nil
}

func (a *runtime) acquire() bool {
	select {
	case a.gate <- struct{}{}:
		return true
	default:
		return false
	}
}
func (a *runtime) release() { <-a.gate }

func (a *runtime) Alive() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.proc == nil {
		return false
	}
	select {
	case <-a.proc.done:
		return false
	default:
		return true
	}
}
func (a *runtime) Ready() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.ready || a.proc == nil {
		return false
	}
	select {
	case <-a.proc.done:
		return false
	default:
		return true
	}
}

// InferenceActive exposes only lifecycle state, never text/audio/identities.
func (a *runtime) InferenceActive() bool { return a.inference.Load() }

// PeakRSSBytes is the worker's lifetime high-water RSS, not combined service RSS.
func (a *runtime) PeakRSSBytes() int64 { return a.peakRSS.Load() }

func (a *runtime) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !a.acquire() {
		return application.ErrRuntimeBusy
	}
	defer a.release()
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return application.ErrRuntimeNotReady
	}
	if a.Ready() {
		return nil
	}
	a.stop()
	scratch, err := os.MkdirTemp("", "dictai-asr-runtime-")
	if err != nil {
		return fmt.Errorf("%w: workspace", application.ErrModelFailure)
	}
	started := false
	defer func() {
		if !started {
			_ = os.RemoveAll(scratch)
		}
	}()
	cmd := exec.Command(a.config.Python, "-u", a.config.Worker, "--model-dir", a.config.ModelDir, "--kind", a.kind,
		"--device", a.config.Device, "--compute-type", a.config.ComputeType,
		"--threads", fmt.Sprint(a.config.Threads), "--concurrency", fmt.Sprint(a.config.Concurrency),
		"--min-free-mib", fmt.Sprint(a.config.MinFreeMiB), "--gpu-lock-dir", filepath.Dir(scratch))
	if a.command != nil {
		cmd = a.command()
	}
	// No token is needed for the verified offline cache. Do not forward credentials.
	cmd.Env = []string{}
	for _, key := range []string{"PATH", "SYSTEMROOT"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	cmd.Env = append(cmd.Env, "HF_HUB_OFFLINE=1", "HF_HUB_DISABLE_TELEMETRY=1", "DO_NOT_TRACK=1", "PYANNOTE_METRICS_ENABLED=0", "OMP_NUM_THREADS="+fmt.Sprint(a.config.Threads), "OPENBLAS_NUM_THREADS="+fmt.Sprint(a.config.Threads), "MKL_NUM_THREADS="+fmt.Sprint(a.config.Threads), "PYTHONDONTWRITEBYTECODE=1")
	if a.config.Device == "cuda" {
		// Container-provisioned CUDA libraries only; credentials remain excluded.
		if value, ok := os.LookupEnv("LD_LIBRARY_PATH"); ok {
			cmd.Env = append(cmd.Env, "LD_LIBRARY_PATH="+value)
		}
	}
	cmd.Env = append(cmd.Env, "TMPDIR="+scratch, "HF_HOME="+filepath.Join(scratch, "hf"), "HOME="+scratch, "XDG_CACHE_HOME="+filepath.Join(scratch, "cache"))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("%w: stdin", application.ErrModelFailure)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		return fmt.Errorf("%w: stdout", application.ErrModelFailure)
	}
	cmd.Stderr = io.Discard // SDK diagnostics can contain paths/text; no provider logs.
	if err = cmd.Start(); err != nil {
		stdin.Close()
		stdout.Close()
		return fmt.Errorf("%w: start", application.ErrModelFailure)
	}
	p := &process{cmd: cmd, stdin: stdin, scan: bufio.NewScanner(stdout), done: make(chan struct{}), scratch: scratch}
	p.scan.Buffer(make([]byte, 4096), 32*1024*1024)
	go func() { _ = cmd.Wait(); close(p.done) }()
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		_ = cmd.Process.Kill()
		_ = stdin.Close()
		<-p.done
		return application.ErrRuntimeNotReady
	}
	a.proc = p
	started = true
	a.mu.Unlock()
	response, err := a.exchange(ctx, p, nil)
	if err != nil {
		a.stop()
		return err
	}
	if response.Event != "ready" || response.Revision != a.revision {
		a.stop()
		return application.ErrModelFailure
	}
	a.mu.Lock()
	if a.proc == p {
		a.ready = true
	}
	a.mu.Unlock()
	return nil
}

func (a *runtime) stop() {
	a.mu.Lock()
	p := a.proc
	a.proc = nil
	a.ready = false
	a.mu.Unlock()
	if p != nil {
		_ = p.cmd.Process.Kill()
		_ = p.stdin.Close()
		<-p.done
		_ = os.RemoveAll(p.scratch)
	}
	a.inference.Store(false)
}

// Close can interrupt an active call. The call owns and joins its reader before
// returning. An idle runtime has no blocked reader goroutine.
func (a *runtime) Close() error {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	a.stop()
	a.gate <- struct{}{} // join any active Start/exchange, including its pipe reader
	a.stop()
	a.release()
	return nil
}

type wireSegment struct {
	StartUS     int64                   `json:"start_us"`
	EndUS       int64                   `json:"end_us"`
	Text        string                  `json:"text"`
	Language    *string                 `json:"language"`
	Confidence  *float64                `json:"confidence"`
	WordTiming  domain.WordTiming       `json:"word_timing"`
	Words       []domain.Word           `json:"words"`
	TextOffsets []transcript.TextOffset `json:"text_offsets"`
}
type response struct {
	Event     string                   `json:"event"`
	Revision  string                   `json:"revision"`
	Error     string                   `json:"error"`
	State     domain.SpeechState       `json:"state"`
	Languages []string                 `json:"languages"`
	Segments  []wireSegment            `json:"segments"`
	PeakRSS   int64                    `json:"peak_rss_bytes"`
	Turns     []transcript.SpeakerTurn `json:"turns"`
}

func runtimeError(code string) error {
	switch code {
	case "runtime_busy":
		return application.ErrRuntimeBusy
	case "invalid_audio":
		return application.ErrInvalidAudio
	case "invalid_model_output":
		return application.ErrInvalidModelOutput
	case "unsupported_language":
		return application.ErrUnsupportedLanguage
	default:
		return application.ErrModelFailure
	}
}

func (a *runtime) exchange(ctx context.Context, p *process, request any) (response, error) {
	type outcome struct {
		value response
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		if request != nil {
			if err := json.NewEncoder(p.stdin).Encode(request); err != nil {
				done <- outcome{err: application.ErrModelFailure}
				return
			}
		}
		for p.scan.Scan() {
			var r response
			if err := json.Unmarshal(p.scan.Bytes(), &r); err != nil {
				done <- outcome{err: application.ErrInvalidModelOutput}
				return
			}
			if r.Event == "inference_enter" {
				a.inference.Store(true)
				continue
			}
			if r.Event == "inference_exit" {
				a.inference.Store(false)
				continue
			}
			if r.Error != "" {
				done <- outcome{err: runtimeError(r.Error)}
				return
			}
			if r.PeakRSS > 0 {
				a.peakRSS.Store(r.PeakRSS)
			}
			done <- outcome{value: r}
			return
		}
		done <- outcome{err: application.ErrModelFailure}
	}()
	select {
	case result := <-done:
		return result.value, result.err
	case <-ctx.Done():
		a.stop() // kill actual native inference; Wait also closes pipes
		<-done   // join the only protocol reader
		return response{}, ctx.Err()
	}
}

func (a *ASR) Transcribe(ctx context.Context, input application.AudioInput, options application.ASROptions) (application.ASRResult, error) {
	var empty application.ASRResult
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if options.Language != "" && options.Language != "ru" && options.Language != "en" || options.Mixed && options.Language != "" {
		return empty, application.ErrUnsupportedLanguage
	}
	if !a.acquire() {
		return empty, application.ErrRuntimeBusy
	}
	defer a.release()
	if !a.Ready() {
		return empty, application.ErrRuntimeNotReady
	}
	a.mu.Lock()
	p := a.proc
	a.mu.Unlock()
	if p == nil {
		return empty, application.ErrRuntimeNotReady
	}
	r, err := a.exchange(ctx, p, map[string]any{"audio": input, "language": options.Language, "mixed": options.Mixed})
	if err != nil {
		if errors.Is(err, application.ErrModelFailure) || errors.Is(err, application.ErrInvalidModelOutput) {
			a.stop()
		}
		return empty, err
	}
	if r.Event != "result" || (r.State != domain.SpeechDetected && r.State != domain.NoSpeech) || (r.State == domain.NoSpeech) != (len(r.Segments) == 0) {
		a.stop()
		return empty, application.ErrInvalidModelOutput
	}
	result := application.ASRResult{State: r.State, RequestedLanguage: options.Language, DetectedLanguages: r.Languages,
		Provenance: domain.EngineVersion{Role: "asr", Name: "faster-whisper/1.2.1;ctranslate2/4.8.3;" + a.config.Device + "-" + a.config.ComputeType, Model: ASRModel, Revision: ASRRevision},
		Output:     transcript.ASROutput{Segments: make([]transcript.ASRSegment, 0, len(r.Segments))}}
	for _, s := range r.Segments {
		result.Output.Segments = append(result.Output.Segments, transcript.ASRSegment{Interval: domain.Interval{StartUS: s.StartUS, EndUS: s.EndUS}, Text: s.Text, Confidence: s.Confidence, Language: s.Language, WordTiming: s.WordTiming, Words: s.Words, TextOffsets: s.TextOffsets})
	}
	// Validate against the real fusion boundary, including UTF-8 offsets and words.
	_, err = transcript.Merge(transcript.Request{Transcript: domain.Transcript{SchemaVersion: domain.SchemaVersion, RecordingID: "adapter-validation", JobID: "adapter-validation", ProcessingVersion: "cpu-v1", Access: domain.AccessContext{OwnerUserID: "adapter-validation"}, DurationUS: input.DurationUS,
		Engines: []domain.EngineVersion{result.Provenance, {Role: "diarization", Name: "validation-only", Model: "not-executed", Revision: "not-executed"}}}, ASR: &result.Output})
	if err != nil {
		a.stop()
		return empty, application.ErrInvalidModelOutput
	}
	return result, nil
}
