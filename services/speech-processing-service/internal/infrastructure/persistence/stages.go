package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/jackc/pgx/v5"
)

type Checkpoint struct {
	Ref     app.ArtifactRef
	Attempt int
}

type FailureReason string

const (
	ReasonDependency    FailureReason = "dependency_unavailable"
	ReasonInvalidInput  FailureReason = "invalid_input"
	ReasonModel         FailureReason = "model_failure"
	ReasonTimeout       FailureReason = "timed_out"
	ReasonCancelled     FailureReason = "cancelled"
	ReasonStorage       FailureReason = "storage_failure"
	ReasonFusion        FailureReason = "fusion_failure"
	ReasonResource      FailureReason = "resource_limit"
	ReasonAuthorization FailureReason = "authorization_failure"
)

func validReason(reason FailureReason) bool {
	switch reason {
	case ReasonDependency, ReasonInvalidInput, ReasonModel, ReasonTimeout, ReasonCancelled, ReasonStorage, ReasonFusion, ReasonResource, ReasonAuthorization:
		return true
	}
	return false
}

// BeginStage reuses an immutable completed checkpoint; failures retry only this
// stage, with a three-attempt budget and DB-clock backoff. A running stage from
// an expired lease counts as an interrupted attempt, never an infinite retry.
func (r *Repository) BeginStage(ctx context.Context, l Lease, stage, inputSHA string) (*Checkpoint, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = LockLease(ctx, tx, l); err != nil {
		return nil, err
	}
	var state, storedSHA string
	var count int
	var artifact []byte
	var retry bool
	var due bool
	err = tx.QueryRow(ctx, `SELECT state,input_sha256,attempt_count,artifact,retryable,COALESCE(next_attempt_at<=clock_timestamp(),true)
 FROM speech_job_stages WHERE job_id=$1 AND stage=$2 FOR UPDATE`, l.Job.ID, stage).Scan(&state, &storedSHA, &count, &artifact, &retry, &due)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if err == nil {
		if storedSHA != inputSHA {
			return nil, ErrConflict
		}
		if state == "completed" {
			var ref app.ArtifactRef
			if err = json.Unmarshal(artifact, &ref); err != nil {
				return nil, err
			}
			if err = ref.Validate(); err != nil {
				return nil, err
			}
			return &Checkpoint{Ref: ref, Attempt: count}, tx.Commit(ctx)
		}
		if state == "running" {
			var generation int64
			if err = tx.QueryRow(ctx, `SELECT lease_generation FROM speech_stage_attempts WHERE job_id=$1 AND stage=$2 AND attempt_number=$3`, l.Job.ID, stage, count).Scan(&generation); err != nil {
				return nil, err
			}
			if generation == l.Generation {
				return nil, ErrConflict
			}
			if _, err = tx.Exec(ctx, `UPDATE speech_stage_attempts SET state='interrupted',reason='worker_lost',finished_at=clock_timestamp(),retryable=$4 WHERE job_id=$1 AND stage=$2 AND attempt_number=$3 AND state='running'`, l.Job.ID, stage, count, count < 3); err != nil {
				return nil, err
			}
		}
		if count >= 3 || (state == "failed" && !retry) {
			if stage == "prepare_audio" && state == "failed" {
				var allowed bool
				var generation int64
				if err = tx.QueryRow(ctx, `SELECT grant_generation,EXISTS(SELECT 1 FROM speech_stage_attempts WHERE job_id=$1 AND stage=$2 AND attempt_number=$3 AND reason='authorization_failure') FROM speech_jobs WHERE job_id=$1`, l.Job.ID, stage, count).Scan(&generation, &allowed); err != nil {
					return nil, err
				}
				if allowed && generation > 0 {
					tag, e := tx.Exec(ctx, `INSERT INTO audio_authorization_continuations(job_id,stage,grant_generation,input_sha256) SELECT $1,$2,$3,$4 WHERE EXISTS(SELECT 1 FROM audio_grant_resumes WHERE job_id=$1 AND generation=$3) ON CONFLICT DO NOTHING`, l.Job.ID, stage, generation, inputSHA)
					if e != nil {
						return nil, e
					}
					if tag.RowsAffected() == 1 {
						if _, e = tx.Exec(ctx, `UPDATE speech_job_stages SET state='running',finished_at=NULL,retryable=false,next_attempt_at=NULL WHERE job_id=$1 AND stage=$2`, l.Job.ID, stage); e != nil {
							return nil, e
						}
						return nil, tx.Commit(ctx)
					}
				}
			}
			if err = tx.Commit(ctx); err != nil {
				return nil, err
			}
			return nil, ErrStageExhausted
		}
		if !due {
			return nil, ErrNotDue
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO speech_job_stages(job_id,stage,input_sha256,attempt_count,state)
 VALUES($1,$2,$3,1,'running') ON CONFLICT(job_id,stage) DO UPDATE SET attempt_count=speech_job_stages.attempt_count+1,
 state='running',started_at=clock_timestamp(),finished_at=NULL,next_attempt_at=NULL,retryable=false`, l.Job.ID, stage, inputSHA)
	if err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO speech_stage_attempts(job_id,stage,attempt_number,lease_generation,state,started_at)
 SELECT job_id,stage,attempt_count,$3,'running',started_at FROM speech_job_stages WHERE job_id=$1 AND stage=$2`, l.Job.ID, stage, l.Generation)
	if err != nil {
		return nil, err
	}
	return nil, tx.Commit(ctx)
}
func (r *Repository) FinishStage(ctx context.Context, l Lease, stage string, ref app.ArtifactRef) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = LockLease(ctx, tx, l); err != nil {
		return err
	}
	b, _ := json.Marshal(ref)
	tag, err := tx.Exec(ctx, `UPDATE speech_job_stages SET state='completed',artifact=$3,finished_at=clock_timestamp(),retryable=false
 WHERE job_id=$1 AND stage=$2 AND state='running'`, l.Job.ID, stage, b)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}
	_, err = tx.Exec(ctx, `UPDATE speech_stage_attempts a SET state='completed',reason='completed',finished_at=s.finished_at,retryable=false,next_attempt_at=NULL
 FROM speech_job_stages s WHERE a.job_id=s.job_id AND a.stage=s.stage AND a.attempt_number=s.attempt_count AND a.state='running' AND s.job_id=$1 AND s.stage=$2`, l.Job.ID, stage)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (r *Repository) FailStage(ctx context.Context, l Lease, stage string, reason FailureReason, retryable bool, backoff time.Duration) error {
	if backoff < 0 || !validReason(reason) {
		return ErrConflict
	}
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = LockLease(ctx, tx, l); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE speech_job_stages SET state='failed',retryable=$3 AND attempt_count<3,
 finished_at=clock_timestamp(),next_attempt_at=clock_timestamp()+$4*interval '1 millisecond'
 WHERE job_id=$1 AND stage=$2 AND state='running'`, l.Job.ID, stage, retryable, backoff.Milliseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrConflict
	}
	_, err = tx.Exec(ctx, `UPDATE speech_stage_attempts a SET state='failed',reason=$3,finished_at=s.finished_at,retryable=s.retryable,next_attempt_at=s.next_attempt_at
 FROM speech_job_stages s WHERE a.job_id=s.job_id AND a.stage=s.stage AND a.attempt_number=s.attempt_count AND a.state='running' AND s.job_id=$1 AND s.stage=$2`, l.Job.ID, stage, string(reason))
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// AdoptStage closes the crash window between immutable object installation and
// its DB checkpoint. It never changes a previously completed/failed attempt.
func (r *Repository) AdoptStage(ctx context.Context, l Lease, stage, inputSHA string, ref app.ArtifactRef) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = LockLease(ctx, tx, l); err != nil {
		return err
	}
	var state, sha string
	var prior []byte
	if err = tx.QueryRow(ctx, `SELECT state,input_sha256,artifact FROM speech_job_stages WHERE job_id=$1 AND stage=$2 FOR UPDATE`, l.Job.ID, stage).Scan(&state, &sha, &prior); err != nil {
		return err
	}
	if sha != inputSHA {
		return ErrConflict
	}
	if state == "completed" {
		var existing app.ArtifactRef
		if err = json.Unmarshal(prior, &existing); err != nil {
			return err
		}
		if existing != ref {
			return ErrConflict
		}
		return tx.Commit(ctx)
	}
	if state != "running" {
		return ErrConflict
	}
	b, _ := json.Marshal(ref)
	_, err = tx.Exec(ctx, `UPDATE speech_job_stages SET state='completed',artifact=$3,finished_at=clock_timestamp(),retryable=false WHERE job_id=$1 AND stage=$2`, l.Job.ID, stage, b)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE speech_stage_attempts a SET state='completed',reason='recovered',finished_at=s.finished_at,retryable=false,next_attempt_at=NULL
 FROM speech_job_stages s WHERE a.job_id=s.job_id AND a.stage=s.stage AND a.attempt_number=s.attempt_count AND a.state='running' AND s.job_id=$1 AND s.stage=$2`, l.Job.ID, stage)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
