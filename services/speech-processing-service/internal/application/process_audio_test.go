package application_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application/transcript"
	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

type prepared struct {
	closes   int
	err      error
	duration int64
}

func (p *prepared) Audio() app.AudioInput {
	duration := p.duration
	if duration == 0 {
		duration = 1000000
	}
	return app.AudioInput{Path: "/private/source.wav", DurationUS: duration}
}

func TestProcessingDeadlineFollowsAudioDuration(t *testing.T) {
	for _, tc := range []struct{ audio, configured, expected time.Duration }{
		{time.Minute, 12 * time.Hour, 30 * time.Minute},
		{time.Hour, 12 * time.Hour, 3 * time.Hour},
		{2 * time.Hour, 12 * time.Hour, 6 * time.Hour},
		{time.Hour, 5 * time.Minute, 5 * time.Minute},
	} {
		p, prepared, _ := pipeline(t)
		p.Timeout = tc.configured
		prepared.duration = tc.audio.Microseconds()
		p.ASR = asrFunc(func(ctx context.Context, _ app.AudioInput, _ app.ASROptions) (app.ASRResult, error) {
			deadline, ok := ctx.Deadline()
			remaining := time.Until(deadline)
			if !ok || remaining > tc.expected || remaining < tc.expected-time.Second {
				t.Fatalf("deadline=%s want=%s", remaining, tc.expected)
			}
			return app.ASRResult{}, app.ErrInvalidAudio
		})
		_, _ = p.Process(context.Background(), testJob())
	}
}
func (p *prepared) Close() error { p.closes++; return p.err }

type prepFunc func(context.Context, app.AudioRequest) (app.PreparedAudio, error)

func (f prepFunc) PrepareAudio(c context.Context, r app.AudioRequest) (app.PreparedAudio, error) {
	return f(c, r)
}

type asrFunc func(context.Context, app.AudioInput, app.ASROptions) (app.ASRResult, error)

func (f asrFunc) Transcribe(c context.Context, i app.AudioInput, o app.ASROptions) (app.ASRResult, error) {
	return f(c, i, o)
}

type diarFunc func(context.Context, app.AudioInput) (app.DiarizationResult, error)

func (f diarFunc) Diarize(c context.Context, i app.AudioInput) (app.DiarizationResult, error) {
	return f(c, i)
}

type storeFunc func(context.Context, app.Artifact) (app.ArtifactRef, error)

func (f storeFunc) Put(c context.Context, a app.Artifact) (app.ArtifactRef, error) { return f(c, a) }

func testJob() app.Job {
	return app.Job{ID: "job-1", RecordingID: "audio-1", ProcessingVersion: "v1", Access: domain.AccessContext{OwnerUserID: "owner"}, TraceID: "trace", CausationID: "upload", EngineRevision: "baseline-1", ConfigRevision: "config-1"}
}
func pipeline(t *testing.T) (*app.ProcessAudio, *prepared, *int) {
	t.Helper()
	p := &prepared{}
	writes := new(int)
	return &app.ProcessAudio{
		Timeout: time.Second,
		Preparation: prepFunc(func(c context.Context, r app.AudioRequest) (app.PreparedAudio, error) {
			if _, ok := c.Deadline(); !ok {
				t.Fatal("no preparation deadline")
			}
			if r.OwnerUserID != "owner" || r.WorkspaceID != nil {
				t.Fatal("wrong access")
			}
			return p, nil
		}),
		ASR: asrFunc(func(context.Context, app.AudioInput, app.ASROptions) (app.ASRResult, error) {
			return app.ASRResult{State: domain.SpeechDetected, Provenance: domain.EngineVersion{Role: "asr", Name: "asr", Model: "a", Revision: "sha1"}, Output: transcript.ASROutput{Segments: []transcript.ASRSegment{{Interval: domain.Interval{StartUS: 0, EndUS: 1000000}, Text: "hello", WordTiming: domain.WordTimingUnavailable, Words: []domain.Word{}}}}}, nil
		}),
		Diarization: diarFunc(func(context.Context, app.AudioInput) (app.DiarizationResult, error) {
			return app.DiarizationResult{State: domain.SpeechDetected, Provenance: domain.EngineVersion{Role: "diarization", Name: "diar", Model: "d", Revision: "sha2"}, Turns: []transcript.SpeakerTurn{{Interval: domain.Interval{StartUS: 0, EndUS: 1000000}, RawSpeakerID: "private-speaker"}}}, nil
		}),
		Artifacts: storeFunc(func(c context.Context, a app.Artifact) (app.ArtifactRef, error) {
			*writes++
			if p.closes != 1 {
				t.Fatal("artifact before cleanup")
			}
			if err := a.Transcript.Validate(); err != nil {
				t.Fatal(err)
			}
			if a.Transcript.JobID != "job-1" || a.Transcript.Access.OwnerUserID != "owner" {
				t.Fatal("untrusted metadata")
			}
			return app.ArtifactRef{URI: "artifact://speech/job-1.json", SHA256: strings.Repeat("a", 64), SizeByte: 100}, nil
		}),
	}, p, writes
}

func TestProcessAudioSuccessAndNoSpeech(t *testing.T) {
	for _, silence := range []bool{false, true} {
		t.Run(map[bool]string{false: "speech", true: "silence"}[silence], func(t *testing.T) {
			p, prepared, writes := pipeline(t)
			if silence {
				asr := p.ASR
				diar := p.Diarization
				p.ASR = asrFunc(func(c context.Context, i app.AudioInput, o app.ASROptions) (app.ASRResult, error) {
					r, e := asr.Transcribe(c, i, o)
					r.State = domain.NoSpeech
					r.Output.Segments = nil
					return r, e
				})
				p.Diarization = diarFunc(func(c context.Context, i app.AudioInput) (app.DiarizationResult, error) {
					r, e := diar.Diarize(c, i)
					r.State = domain.NoSpeech
					r.Turns = nil
					return r, e
				})
			}
			r, err := p.Process(context.Background(), testJob())
			if err != nil {
				t.Fatal(err)
			}
			if *writes != 1 || prepared.closes != 1 || r.Artifact.URI == "" {
				t.Fatal("missing artifact or cleanup")
			}
			if silence && (r.SpeechState != domain.NoSpeech || r.SegmentCount != 0 || r.SpeakerCount != 0) {
				t.Fatal("invalid silence")
			}
			if !silence && (r.SegmentCount != 1 || r.SpeakerCount != 1) {
				t.Fatal("fusion missing")
			}
		})
	}
}

func TestProcessAudioStageFailures(t *testing.T) {
	failure := errors.New("private transcript must not leak")
	for _, stage := range []app.Stage{app.StageInput, app.StagePreparation, app.StageASR, app.StageDiarization, app.StageFusion, app.StageValidation, app.StageCleanup, app.StageStorage} {
		t.Run(string(stage), func(t *testing.T) {
			p, prepared, writes := pipeline(t)
			j := testJob()
			switch stage {
			case app.StageInput:
				j.Access.OwnerUserID = ""
			case app.StagePreparation:
				p.Preparation = prepFunc(func(context.Context, app.AudioRequest) (app.PreparedAudio, error) { return nil, failure })
			case app.StageASR:
				p.ASR = asrFunc(func(context.Context, app.AudioInput, app.ASROptions) (app.ASRResult, error) {
					return app.ASRResult{}, failure
				})
			case app.StageDiarization:
				p.Diarization = diarFunc(func(context.Context, app.AudioInput) (app.DiarizationResult, error) {
					return app.DiarizationResult{}, failure
				})
			case app.StageFusion:
				prior := p.Diarization
				p.Diarization = diarFunc(func(c context.Context, i app.AudioInput) (app.DiarizationResult, error) {
					r, e := prior.Diarize(c, i)
					r.Turns[0].EndUS = 2000000
					return r, e
				})
			case app.StageValidation:
				p.Combined = combinedFunc(func(context.Context, app.AudioInput) (domain.Transcript, error) { return domain.Transcript{}, nil })
				p.ASR = nil
				p.Diarization = nil
			case app.StageCleanup:
				prepared.err = failure
			case app.StageStorage:
				p.Artifacts = storeFunc(func(context.Context, app.Artifact) (app.ArtifactRef, error) { return app.ArtifactRef{}, failure })
			}
			r, err := p.Process(context.Background(), j)
			var se *app.StageError
			if !errors.As(err, &se) || se.Stage != stage {
				t.Fatalf("want %s, got %v", stage, err)
			}
			if strings.Contains(err.Error(), "private transcript") {
				t.Fatal("private error leaked")
			}
			if r.Artifact.URI != "" || *writes != 0 {
				t.Fatal("failed processing was completed")
			}
			wantCloses := 1
			if stage == app.StageInput || stage == app.StagePreparation {
				wantCloses = 0
			}
			if prepared.closes != wantCloses {
				t.Fatalf("cleanup calls: %d", prepared.closes)
			}
		})
	}
}

type combinedFunc func(context.Context, app.AudioInput) (domain.Transcript, error)

func (f combinedFunc) Process(c context.Context, i app.AudioInput) (domain.Transcript, error) {
	return f(c, i)
}

func TestProcessAudioCancellationAndDeadline(t *testing.T) {
	for _, stage := range []string{"before", "asr", "diarization", "storage"} {
		t.Run(stage, func(t *testing.T) {
			p, prepared, _ := pipeline(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch stage {
			case "before":
				cancel()
			case "asr":
				p.ASR = asrFunc(func(c context.Context, _ app.AudioInput, _ app.ASROptions) (app.ASRResult, error) {
					cancel()
					<-c.Done()
					return app.ASRResult{}, c.Err()
				})
			case "diarization":
				p.Timeout = time.Millisecond
				p.Diarization = diarFunc(func(c context.Context, _ app.AudioInput) (app.DiarizationResult, error) {
					<-c.Done()
					return app.DiarizationResult{}, c.Err()
				})
			case "storage":
				p.Artifacts = storeFunc(func(c context.Context, _ app.Artifact) (app.ArtifactRef, error) {
					cancel()
					return app.ArtifactRef{}, c.Err()
				})
			}
			_, err := p.Process(ctx, testJob())
			var se *app.StageError
			if !errors.As(err, &se) || se.Retryable || (!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)) {
				t.Fatalf("bad cancellation: %v", err)
			}
			if stage != "before" && prepared.closes != 1 {
				t.Fatal("not cleaned")
			}
		})
	}
}

func TestProcessAudioRejectsInvalidArtifactReference(t *testing.T) {
	p, _, _ := pipeline(t)
	p.Artifacts = storeFunc(func(context.Context, app.Artifact) (app.ArtifactRef, error) {
		return app.ArtifactRef{URI: "https://public/token"}, nil
	})
	_, err := p.Process(context.Background(), testJob())
	var se *app.StageError
	if !errors.As(err, &se) || se.Stage != app.StageStorage || se.Retryable {
		t.Fatal(err)
	}
}

func TestOversizedTopLevelLanguageNeverReachesStore(t *testing.T) {
	p, _, writes := pipeline(t)
	lang := "en" + strings.Repeat("-aaaaaaaa", int(app.MaxArtifactBytes/9)+1)
	p.Combined = combinedFunc(func(context.Context, app.AudioInput) (domain.Transcript, error) {
		return domain.Transcript{State: domain.NoSpeech, Language: &lang, Engines: []domain.EngineVersion{{Role: "combined", Name: "test", Model: "test", Revision: "one"}}, Speakers: []domain.Speaker{}, Segments: []domain.Segment{}}, nil
	})
	p.ASR = nil
	p.Diarization = nil
	_, err := p.Process(context.Background(), testJob())
	var se *app.StageError
	if !errors.As(err, &se) || se.Stage != app.StageValidation || *writes != 0 {
		t.Fatalf("oversized output stored: %v", err)
	}
}
