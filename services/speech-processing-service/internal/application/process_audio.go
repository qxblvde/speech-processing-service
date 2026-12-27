package application

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

const MaxArtifactBytes int64 = 50 * 1024 * 1024

type Stage string

const (
	StageInput       Stage = "input"
	StagePreparation Stage = "preparation"
	StageASR         Stage = "asr"
	StageDiarization Stage = "diarization"
	StageEngine      Stage = "engine"
	StageFusion      Stage = "fusion"
	StageValidation  Stage = "validation"
	StageCleanup     Stage = "cleanup"
	StageStorage     Stage = "storage"
	StageTimeout     Stage = "timeout"
)

// StageError contains classification, never private model output in Error().
// The cause is retained only for errors.Is/As and must not be logged verbatim.
type StageError struct {
	Stage     Stage
	Retryable bool
	Cause     error
}

func (e *StageError) Error() string { return "speech processing failed at " + string(e.Stage) }
func (e *StageError) Unwrap() error { return e.Cause }

func stageError(stage Stage, cause error, transient bool) error {
	if cause == nil {
		return nil
	}
	retry := transient
	if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) ||
		errors.Is(cause, ErrInvalidAudio) || errors.Is(cause, ErrInvalidModelOutput) || errors.Is(cause, ErrUnsupportedLanguage) {
		retry = false
	}
	var classified *StageError
	if errors.As(cause, &classified) {
		retry = classified.Retryable
	}
	return &StageError{Stage: stage, Retryable: retry, Cause: cause}
}

type Job struct {
	ID                string               `json:"job_id"`
	RecordingID       string               `json:"audio_id"`
	ProcessingVersion string               `json:"processing_version"`
	Access            domain.AccessContext `json:"access"`
	TraceID           string               `json:"trace_id"`
	CausationID       string               `json:"causation_id"`
	EngineRevision    string               `json:"engine_revision"`
	ConfigRevision    string               `json:"config_revision"`
	Options           ASROptions           `json:"asr_options"`
}

func (j Job) Validate() error {
	for _, s := range []string{j.ID, j.RecordingID, j.ProcessingVersion, j.Access.OwnerUserID, j.TraceID, j.CausationID, j.EngineRevision, j.ConfigRevision} {
		if !validID(s) {
			return errors.New("invalid job identity or revision")
		}
	}
	if j.Access.WorkspaceID != nil && !validID(*j.Access.WorkspaceID) {
		return errors.New("invalid workspace")
	}
	if j.Options.Language != "" && j.Options.Language != "ru" && j.Options.Language != "en" {
		return ErrUnsupportedLanguage
	}
	if j.Options.Mixed && j.Options.Language != "" {
		return ErrUnsupportedLanguage
	}
	return nil
}
func validID(s string) bool {
	return s != "" && len(s) <= 128 && utf8.ValidString(s) && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
}

type PreparedAudio interface {
	Audio() AudioInput
	Close() error
}

type AudioPreparation interface {
	PrepareAudio(context.Context, AudioRequest) (PreparedAudio, error)
}

type TimelineFusion interface {
	Fuse(context.Context, transcript.Request) (domain.Transcript, error)
}

// ProcessingClock measures total elapsed processing since the first durable
// start. Recovery must include previous attempts and worker downtime.
type ProcessingClock interface {
	Elapsed(context.Context) (time.Duration, error)
}

type Processed struct {
	Artifact     ArtifactRef
	SpeechState  domain.SpeechState
	Language     *string
	SegmentCount int
	SpeakerCount int
}

func (p Processed) Validate() error {
	if err := p.Artifact.Validate(); err != nil {
		return err
	}
	if p.SegmentCount < 0 || p.SegmentCount > 1000000 || p.SpeakerCount < 0 || p.SpeakerCount > 10000 {
		return errors.New("invalid preview counts")
	}
	if p.SpeechState == domain.NoSpeech {
		if p.SegmentCount != 0 || p.SpeakerCount != 0 {
			return errors.New("invalid no-speech preview")
		}
	} else if p.SpeechState != domain.SpeechDetected || p.SegmentCount == 0 {
		return errors.New("invalid speech preview")
	}
	if p.Language != nil && (len(*p.Language) > 255 || !previewLanguage.MatchString(*p.Language)) {
		return errors.New("invalid preview language")
	}
	return nil
}

var previewLanguage = regexp.MustCompile(`^[A-Za-z]{2,8}(-[A-Za-z0-9]{1,8})*$`)

// ProcessAudio owns one recording's orchestration only. Durable state and event
// publication belong to the worker transaction, never this use case.
type ProcessAudio struct {
	Preparation AudioPreparation
	ASR         ASR
	Diarization Diarization
	Combined    Engine
	Fusion      TimelineFusion
	Artifacts   ArtifactStore
	Clock       ProcessingClock
	Timeout     time.Duration
}

func (p *ProcessAudio) remaining(ctx context.Context, started time.Time, budget time.Duration) (time.Time, error) {
	if p.Clock == nil {
		return started.Add(budget), nil
	}
	measured := time.Now()
	elapsed, err := p.Clock.Elapsed(ctx)
	if err != nil {
		return time.Time{}, stageError(StageInput, err, true)
	}
	if elapsed < 0 {
		return time.Time{}, stageError(StageInput, errors.New("invalid processing clock"), false)
	}
	if elapsed >= budget {
		return time.Time{}, stageError(StageTimeout, context.DeadlineExceeded, false)
	}
	return measured.Add(budget - elapsed), nil
}

func (p *ProcessAudio) Process(ctx context.Context, job Job) (result Processed, err error) {
	if err := job.Validate(); err != nil {
		return result, stageError(StageInput, err, false)
	}
	if p.Preparation == nil || p.Artifacts == nil || p.Timeout <= 0 ||
		(p.Combined == nil && (p.ASR == nil || p.Diarization == nil)) || (p.Combined != nil && (p.ASR != nil || p.Diarization != nil)) {
		return result, stageError(StageInput, errors.New("invalid processing configuration"), false)
	}
	started := time.Now()
	deadline, err := p.remaining(ctx, started, min(p.Timeout, 6*time.Hour))
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return result, stageError(StageInput, err, false)
	}
	prepared, err := p.Preparation.PrepareAudio(ctx, AudioRequest{RecordingID: job.RecordingID, OwnerUserID: job.Access.OwnerUserID, WorkspaceID: job.Access.WorkspaceID})
	if err != nil {
		return result, stageError(StagePreparation, err, false)
	}
	if prepared == nil {
		return result, stageError(StagePreparation, errors.New("missing prepared audio"), false)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := prepared.Close(); closeErr != nil {
				err = errors.Join(err, stageError(StageCleanup, closeErr, true))
			}
		}
	}()
	input := prepared.Audio()
	if input.Path == "" || input.DurationUS <= 0 || input.DurationUS > domain.MaxTimeUS {
		return result, stageError(StagePreparation, ErrInvalidAudio, false)
	}
	// The configured timeout may tighten the normative duration-based budget.
	// Anchor it before preparation so setup time cannot extend the deadline.
	budget := min(6*time.Hour, max(30*time.Minute, 3*time.Duration(input.DurationUS)*time.Microsecond))
	deadline, err = p.remaining(ctx, started, budget)
	if err != nil {
		return result, err
	}
	ctx, stopProcessing := context.WithDeadline(ctx, deadline)
	defer stopProcessing()
	meta := domain.Transcript{SchemaVersion: domain.SchemaVersion, RecordingID: job.RecordingID, JobID: job.ID, ProcessingVersion: job.ProcessingVersion, Access: job.Access, DurationUS: input.DurationUS}
	var canonical domain.Transcript
	if p.Combined != nil {
		canonical, err = p.Combined.Process(ctx, input)
		if err != nil {
			return result, stageError(StageEngine, err, true)
		}
		// Engine output cannot substitute job ownership or recording identity.
		canonical.SchemaVersion = meta.SchemaVersion
		canonical.RecordingID = meta.RecordingID
		canonical.JobID = meta.JobID
		canonical.ProcessingVersion = meta.ProcessingVersion
		canonical.Access = meta.Access
		canonical.DurationUS = meta.DurationUS
	} else {
		if err = ctx.Err(); err != nil {
			return result, stageError(StageASR, err, false)
		}
		asr, asrErr := p.ASR.Transcribe(ctx, input, job.Options)
		if asrErr != nil {
			return result, stageError(StageASR, asrErr, true)
		}
		if (asr.State != domain.NoSpeech && asr.State != domain.SpeechDetected) || (asr.State == domain.NoSpeech) != (len(asr.Output.Segments) == 0) {
			return result, stageError(StageASR, ErrInvalidModelOutput, false)
		}
		if err = ctx.Err(); err != nil {
			return result, stageError(StageDiarization, err, false)
		}
		diar, diarErr := p.Diarization.Diarize(ctx, input)
		if diarErr != nil {
			return result, stageError(StageDiarization, diarErr, true)
		}
		if (diar.State != domain.NoSpeech && diar.State != domain.SpeechDetected) || (diar.State == domain.NoSpeech) != (len(diar.Turns) == 0) {
			return result, stageError(StageDiarization, ErrInvalidModelOutput, false)
		}
		meta.Engines = []domain.EngineVersion{asr.Provenance, diar.Provenance}
		if job.Options.Language != "" {
			lang := job.Options.Language
			meta.Language = &lang
		} else if len(asr.DetectedLanguages) == 1 {
			lang := asr.DetectedLanguages[0]
			meta.Language = &lang
		}
		if err = boundASR(asr); err != nil || len(diar.Turns) > 1000000 {
			return result, stageError(StageFusion, errors.New("timeline limit exceeded"), false)
		}
		request := transcript.Request{Transcript: meta, ASR: &asr.Output, Diarization: diar.Turns}
		if p.Fusion != nil {
			canonical, err = p.Fusion.Fuse(ctx, request)
		} else {
			canonical, err = transcript.MergeContext(ctx, request)
		}
		if err != nil {
			return result, stageError(StageFusion, err, false)
		}
	}
	if err = ctx.Err(); err != nil {
		return result, stageError(StageValidation, err, false)
	}
	if err = ValidateArtifact(Artifact{RecordingID: job.RecordingID, JobID: job.ID, Transcript: canonical}); err != nil {
		return result, stageError(StageValidation, err, false)
	}
	// Complete cleanup before committing an artifact; a cleanup failure cannot
	// produce a successful completion. Close is required to be idempotent.
	closed = true
	if err = prepared.Close(); err != nil {
		return result, stageError(StageCleanup, err, true)
	}
	if err = ctx.Err(); err != nil {
		return result, stageError(StageStorage, err, false)
	}
	ref, putErr := p.Artifacts.Put(ctx, Artifact{RecordingID: job.RecordingID, JobID: job.ID, Transcript: canonical})
	if putErr != nil {
		return result, stageError(StageStorage, putErr, true)
	}
	if err = ref.Validate(); err != nil {
		return result, stageError(StageStorage, err, false)
	}
	if err = ctx.Err(); err != nil {
		return result, stageError(StageStorage, err, false)
	}
	return Processed{Artifact: ref, SpeechState: canonical.State, Language: canonical.Language, SegmentCount: len(canonical.Segments), SpeakerCount: len(canonical.Speakers)}, nil
}

func boundASR(result ASRResult) error {
	if len(result.Output.Segments) > 1000000 {
		return errors.New("segment limit")
	}
	var size int64
	for _, seg := range result.Output.Segments {
		size += int64(len(seg.Text))*6 + 512
		if len(seg.Words) > 1000000 || len(seg.TextOffsets) > 1000000 {
			return errors.New("word limit")
		}
		for _, w := range seg.Words {
			size += int64(len(w.Text))*6 + 256
		}
		if size > MaxArtifactBytes {
			return errors.New("text limit")
		}
	}
	return nil
}

func ValidateArtifact(a Artifact) error {
	t := a.Transcript
	if a.RecordingID != t.RecordingID || a.JobID != t.JobID {
		return errors.New("artifact identity mismatch")
	}
	if len(t.Segments) > 1000000 || len(t.Speakers) > 10000 || len(t.Engines) > 2 {
		return errors.New("artifact collection limit")
	}
	// Conservative upper bound for JSON escaping and structural overhead. No
	// additional unbounded serialization buffer is allocated to measure it.
	size := int64(8192)
	for _, id := range []string{t.SchemaVersion, t.RecordingID, t.JobID, t.ProcessingVersion, t.Access.OwnerUserID} {
		size += 6 * int64(len(id))
	}
	if t.Access.WorkspaceID != nil {
		size += 6 * int64(len(*t.Access.WorkspaceID))
	}
	if t.Language != nil {
		if len(*t.Language) > 255 {
			return errors.New("artifact language limit")
		}
		size += 6 * int64(len(*t.Language))
	}
	for _, e := range t.Engines {
		size += 6 * int64(len(e.Name)+len(e.Model)+len(e.Revision))
	}
	for _, s := range t.Speakers {
		size += 6*int64(len(s.ID)+len(s.Label)) + 64
	}
	for _, s := range t.Segments {
		size += 6*int64(len(s.Text)+len(s.SpeakerID)) + 512
		if s.Language != nil {
			size += 6 * int64(len(*s.Language))
		}
		if len(s.Words) > 1000000 {
			return errors.New("artifact word limit")
		}
		for _, w := range s.Words {
			size += 6*int64(len(w.Text)) + 256
			if w.Language != nil {
				size += 6 * int64(len(*w.Language))
			}
		}
		if size > MaxArtifactBytes {
			return errors.New("artifact text limit")
		}
	}
	if size > MaxArtifactBytes {
		return errors.New("artifact size limit")
	}
	return t.Validate()
}

var artifactURI = regexp.MustCompile(`^artifact://[A-Za-z0-9._~/-]+$`)
var artifactSHA = regexp.MustCompile(`^[a-f0-9]{64}$`)

func (a ArtifactRef) Validate() error {
	if len(a.URI) > 512 || !artifactURI.MatchString(a.URI) || !artifactSHA.MatchString(a.SHA256) || a.SizeByte <= 0 || a.SizeByte > MaxArtifactBytes {
		return fmt.Errorf("invalid canonical artifact reference")
	}
	return nil
}
