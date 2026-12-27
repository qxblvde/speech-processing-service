package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"log/slog"
	"os"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
)

var ErrWorkerInterrupted = errors.New("speech worker interrupted")

// CheckpointPipeline wraps replaceable stage ports with durable checkpoints.
// One instance belongs to one leased job; it is never shared across workers.
type CheckpointPipeline struct {
	Repository *p.Repository
	Files      *p.FileArtifacts
	Lease      p.Lease
	Base       app.ProcessAudio
	Backoff    time.Duration
	fault      func(string) error
	refs       map[string]app.ArtifactRef
}

func (c *CheckpointPipeline) Process(ctx context.Context, j app.Job) (app.Processed, error) {
	if c.Repository == nil || c.Files == nil || c.Base.Preparation == nil || c.Base.ASR == nil || c.Base.Diarization == nil || c.Base.Combined != nil || c.Backoff < 0 {
		return app.Processed{}, errors.New("invalid checkpoint pipeline")
	}
	if c.Lease.Job.ID != j.ID {
		return app.Processed{}, p.ErrConflict
	}
	c.refs = make(map[string]app.ArtifactRef)
	ctx = p.ArtifactContext(ctx, j.ID)
	scope, err := workspacecleanup.JobScope(ctx, c.Repository.DB, j.ID)
	if err != nil {
		return app.Processed{}, err
	}
	ctx = workspacecleanup.WithWorkspaceIO(ctx, c.Repository.DB, scope)
	release, err := workspacecleanup.Gate(ctx, c.Repository.DB, scope)
	if err != nil {
		return app.Processed{}, err
	}
	defer release()
	ctx, stop := workspacecleanup.Watch(ctx, c.Repository.DB, scope)
	defer stop()

	base := c.Base
	base.Clock = c
	base.Preparation = preparationCheckpoint{c}
	base.ASR = asrCheckpoint{c}
	base.Diarization = diarCheckpoint{c}
	base.Fusion = fusionCheckpoint{c}
	base.Artifacts = artifactCheckpoint{c}
	return base.Process(ctx, j)
}

func (c *CheckpointPipeline) Elapsed(ctx context.Context) (time.Duration, error) {
	return c.Repository.ProcessingElapsed(ctx, c.Lease)
}
func (c *CheckpointPipeline) hash(stage string, inputs ...string) string {
	// Causal IDs are stable because the persisted original Job is used.
	b, _ := json.Marshal(struct {
		Job    app.Job
		Stage  string
		Inputs []string
	}{c.Lease.Job, stage, inputs})
	return digest(b)
}
func (c *CheckpointPipeline) hit(point string) error {
	if c.fault != nil {
		return c.fault(point)
	}
	return nil
}
func stageFailure(stage app.Stage, err error, retry bool) error {
	return &app.StageError{Stage: stage, Retryable: retry, Cause: err}
}
func failureReason(stage app.Stage, err error) p.FailureReason {
	if errors.Is(err, delegation.ErrRenewable) {
		return p.ReasonAuthorization
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return p.ReasonTimeout
	}
	if errors.Is(err, context.Canceled) {
		return p.ReasonCancelled
	}
	if errors.Is(err, app.ErrInvalidAudio) || errors.Is(err, app.ErrUnsupportedLanguage) || errors.Is(err, app.ErrInvalidModelOutput) {
		return p.ReasonInvalidInput
	}
	if errors.Is(err, app.ErrModelFailure) {
		return p.ReasonModel
	}
	if stage == app.StageStorage {
		return p.ReasonStorage
	}
	if stage == app.StageFusion {
		return p.ReasonFusion
	}
	return p.ReasonDependency
}

func checkpoint[T any](ctx context.Context, c *CheckpointPipeline, stage string, appStage app.Stage, inputSHA string, operation func() (T, error), validate func(T) error) (T, error) {
	var value T
	key := "checkpoint:" + c.Lease.Job.ID + ":" + stage + ":" + inputSHA
	ref, found, err := c.Files.FindJSON(ctx, key, &value)
	if err != nil {
		return value, stageFailure(appStage, err, false)
	}
	if found {
		if validate != nil {
			if err = validate(value); err != nil {
				return value, stageFailure(appStage, err, false)
			}
		}
		if err = c.Repository.AdoptStage(ctx, c.Lease, stage, inputSHA, ref); err != nil {
			return value, stageFailure(appStage, err, true)
		}
		c.refs[stage] = ref
		return value, nil
	}
	cached, err := c.Repository.BeginStage(ctx, c.Lease, stage, inputSHA)
	if err != nil {
		return value, stageFailure(appStage, err, !errors.Is(err, p.ErrStageExhausted) && !errors.Is(err, p.ErrConflict))
	}
	if cached != nil {
		if err = c.Files.GetJSON(ctx, cached.Ref, &value); err != nil {
			return value, stageFailure(appStage, err, false)
		}
		if validate != nil {
			if err = validate(value); err != nil {
				return value, stageFailure(appStage, err, false)
			}
		}
		c.refs[stage] = cached.Ref
		return value, nil
	}
	started := time.Now()
	slog.Info("speech stage started", "job_id", c.Lease.Job.ID, "audio_id", c.Lease.Job.RecordingID, "correlation_id", c.Lease.Job.TraceID, "stage", stage, "model_version", c.Lease.Job.EngineRevision)
	value, err = operation()
	invalid := false
	if err == nil && validate != nil {
		err = validate(value)
		invalid = err != nil
	}
	outcome := "completed"
	if err != nil {
		outcome = "failed"
	}
	slog.Info("speech stage finished", "job_id", c.Lease.Job.ID, "audio_id", c.Lease.Job.RecordingID, "correlation_id", c.Lease.Job.TraceID, "stage", stage, "model_version", c.Lease.Job.EngineRevision, "outcome", outcome, "duration_seconds", time.Since(started).Seconds())
	if err != nil {
		retry := !invalid && appStage != app.StageFusion && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, app.ErrInvalidAudio) && !errors.Is(err, app.ErrInvalidModelOutput) && !errors.Is(err, app.ErrUnsupportedLanguage)
		var se *app.StageError
		if errors.As(err, &se) {
			retry = se.Retryable
		}
		if errors.Is(context.Cause(ctx), ErrWorkerInterrupted) {
			return value, stageFailure(appStage, err, true)
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if saveErr := c.Repository.FailStage(cleanup, c.Lease, stage, failureReason(appStage, err), retry, c.Backoff); saveErr != nil {
			return value, stageFailure(appStage, saveErr, true)
		}
		if retry {
			if saveErr := c.Repository.DB.QueryRow(cleanup, `SELECT retryable FROM speech_job_stages WHERE job_id=$1 AND stage=$2`, c.Lease.Job.ID, stage).Scan(&retry); saveErr != nil {
				return value, stageFailure(appStage, saveErr, true)
			}
		}
		return value, stageFailure(appStage, err, retry)
	}
	if err = ctx.Err(); err != nil {
		return value, stageFailure(appStage, err, false)
	}
	ref, err = c.Files.PutJSON(ctx, key, value)
	if err != nil {
		return value, stageFailure(appStage, err, true)
	}
	// Fault here simulates SIGKILL after durable artifact, before DB checkpoint.
	if err = c.hit("after_checkpoint:" + stage); err != nil {
		return value, stageFailure(appStage, err, true)
	}
	if err = c.Repository.FinishStage(ctx, c.Lease, stage, ref); err != nil {
		return value, stageFailure(appStage, err, true)
	}
	c.refs[stage] = ref
	return value, nil
}

type audioManifest struct {
	Source app.ArtifactRef `json:"source"`
	Input  app.AudioInput  `json:"input"`
}
type durableAudio struct{ input app.AudioInput }

func (p durableAudio) Audio() app.AudioInput { return p.input }
func (p durableAudio) Close() error          { return nil } // retained durable checkpoint, no temporary handles
type preparationCheckpoint struct{ c *CheckpointPipeline }

func (w preparationCheckpoint) PrepareAudio(ctx context.Context, r app.AudioRequest) (app.PreparedAudio, error) {
	c := w.c
	hash := c.hash("prepare_audio")
	manifest, err := checkpoint(ctx, c, "prepare_audio", app.StagePreparation, hash, func() (audioManifest, error) {
		prepared, err := c.Base.Preparation.PrepareAudio(ctx, r)
		if err != nil {
			return audioManifest{}, err
		}
		if prepared == nil {
			return audioManifest{}, app.ErrInvalidAudio
		}
		input := prepared.Audio()
		file, err := os.Open(input.Path)
		if err != nil {
			prepared.Close()
			return audioManifest{}, err
		}
		source, copyErr := c.Files.PutAudio(ctx, "source:"+c.Lease.Job.ID+":"+hash, file)
		closeErr := file.Close()
		cleanupErr := prepared.Close()
		if copyErr != nil {
			return audioManifest{}, copyErr
		}
		if closeErr != nil {
			return audioManifest{}, closeErr
		}
		if cleanupErr != nil {
			return audioManifest{}, stageFailure(app.StagePreparation, cleanupErr, true)
		}
		input.Path = ""
		return audioManifest{Source: source, Input: input}, nil
	}, func(m audioManifest) error {
		if m.Input.DurationUS <= 0 || m.Input.DurationUS > 7200000000 || len(m.Input.Windows) > 10000 || m.Input.Path != "" {
			return app.ErrInvalidAudio
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err = c.Repository.DB.Exec(ctx, `UPDATE speech_jobs SET audio_duration_us=$2 WHERE job_id=$1 AND generation=$3 AND lease_owner=$4`, c.Lease.Job.ID, manifest.Input.DurationUS, c.Lease.Generation, c.Lease.Worker); err != nil {
		return nil, stageFailure(app.StagePreparation, err, true)
	}
	path, err := c.Files.AudioPath(ctx, manifest.Source)
	if err != nil {
		return nil, stageFailure(app.StagePreparation, err, false)
	}
	manifest.Input.Path = path
	return durableAudio{manifest.Input}, nil
}

type asrCheckpoint struct{ c *CheckpointPipeline }

func (w asrCheckpoint) Transcribe(ctx context.Context, input app.AudioInput, options app.ASROptions) (app.ASRResult, error) {
	c := w.c
	return checkpoint(ctx, c, "asr", app.StageASR, c.hash("asr", c.refs["prepare_audio"].SHA256), func() (app.ASRResult, error) { return c.Base.ASR.Transcribe(ctx, input, options) }, func(r app.ASRResult) error {
		if r.Provenance.Role != "asr" || (r.State != domain.NoSpeech && r.State != domain.SpeechDetected) || (r.State == domain.NoSpeech) != (len(r.Output.Segments) == 0) {
			return app.ErrInvalidModelOutput
		}
		return nil
	})
}

type diarCheckpoint struct{ c *CheckpointPipeline }

func (w diarCheckpoint) Diarize(ctx context.Context, input app.AudioInput) (app.DiarizationResult, error) {
	c := w.c
	return checkpoint(ctx, c, "diarization", app.StageDiarization, c.hash("diarization", c.refs["prepare_audio"].SHA256), func() (app.DiarizationResult, error) { return c.Base.Diarization.Diarize(ctx, input) }, func(r app.DiarizationResult) error {
		if r.Provenance.Role != "diarization" || (r.State != domain.NoSpeech && r.State != domain.SpeechDetected) || (r.State == domain.NoSpeech) != (len(r.Turns) == 0) {
			return app.ErrInvalidModelOutput
		}
		return nil
	})
}

type fusionCheckpoint struct{ c *CheckpointPipeline }

func (w fusionCheckpoint) Fuse(ctx context.Context, r transcript.Request) (domain.Transcript, error) {
	c := w.c
	return checkpoint(ctx, c, "timeline_fusion", app.StageFusion, c.hash("timeline_fusion", c.refs["asr"].SHA256, c.refs["diarization"].SHA256), func() (domain.Transcript, error) { return transcript.MergeContext(ctx, r) }, func(t domain.Transcript) error {
		return app.ValidateArtifact(app.Artifact{RecordingID: c.Lease.Job.RecordingID, JobID: c.Lease.Job.ID, Transcript: t})
	})
}

type artifactCheckpoint struct{ c *CheckpointPipeline }

func (w artifactCheckpoint) Put(ctx context.Context, a app.Artifact) (app.ArtifactRef, error) {
	c := w.c
	return checkpoint(ctx, c, "persist_canonical", app.StageStorage, c.hash("persist_canonical", c.refs["timeline_fusion"].SHA256), func() (app.ArtifactRef, error) {
		if err := c.hit("before_canonical"); err != nil {
			return app.ArtifactRef{}, err
		}
		ref, err := c.Files.Put(ctx, a)
		if err != nil {
			return ref, err
		}
		return ref, c.hit("after_canonical")
	}, func(ref app.ArtifactRef) error { return ref.Validate() })
}
