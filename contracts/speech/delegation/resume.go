package delegation

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	speech "github.com/DictAI/Microservices/contracts/speech"
	"github.com/jackc/pgx/v5"
)

type Reference struct {
	GrantID string `json:"grant_id"`
	Version string `json:"version"`
}
type Resume struct {
	Subject    string `json:"subject"`
	EventID    string `json:"event_id"`
	JobID      string `json:"job_id"`
	GrantID    string `json:"grant_id"`
	Generation int64  `json:"grant_generation"`
}
type Reissue struct {
	JobID           string `json:"job_id"`
	PreviousGrantID string `json:"previous_grant_id"`
}

// Reissue requires fresh owner authorization and current policy before entering;
// the callback repeats workspace/session checks while locked, before any writes.
func (r *Registry) Reissue(ctx context.Context, audio, owner, key string, in Reissue, policy func(context.Context, Source) error) (Resume, error) {
	var out Resume
	if key == "" || len(key) > 128 || strings.TrimSpace(key) != key || strings.ContainsAny(key, "\r\n\x00") || policy == nil {
		return out, ErrDenied
	}
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback(ctx)
	// Job lock is also held by cancellation. Source lock fences deletion trigger.
	var state, caller, previous string
	var auth, cancelled, tombstone, available bool
	var generation int64
	var src Source
	err = tx.QueryRow(ctx, `SELECT j.state,j.authorization_failure,j.cancel_requested_at IS NOT NULL,g.caller_principal,g.grant_id,j.grant_generation,s.audio_id,s.owner_user_id,COALESCE(s.workspace_id,''),s.object_key,s.version_id,s.sha256,s.byte_size,s.tombstoned_at IS NOT NULL,g.not_after<=clock_timestamp() OR g.read_count>=20
 FROM speech_jobs j JOIN audio_processing_grants g ON g.job_id=j.job_id JOIN audio_source_versions s ON s.audio_id=g.audio_id WHERE j.job_id=$1 AND j.audio_id=$2 AND j.owner_user_id=$3 AND g.grant_id=$4 AND j.processing_version=g.processing_version FOR UPDATE OF j,s,g`, in.JobID, audio, owner, in.PreviousGrantID).Scan(&state, &auth, &cancelled, &caller, &previous, &generation, &src.AudioID, &src.OwnerID, &src.WorkspaceID, &src.Key, &src.Version, &src.SHA256, &src.Size, &tombstone, &available)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrDenied
	}
	if err != nil {
		return out, err
	}
	if err = policy(ctx, src); err != nil {
		return out, err
	}
	var old, grant, event string
	var gen int64
	err = tx.QueryRow(ctx, `SELECT old_grant_id,new_grant_id,event_id,generation FROM audio_grant_resumes WHERE owner_user_id=$1 AND job_id=$2 AND idempotency_key=$3`, owner, in.JobID, key).Scan(&old, &grant, &event, &gen)
	if err == nil {
		if old != in.PreviousGrantID {
			return out, ErrDenied
		}
		return Resume{ResumeSubject, event, in.JobID, grant, gen}, tx.Commit(ctx)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if state != "failed" || !auth || cancelled || tombstone || !available {
		return out, ErrDenied
	}
	if _, err = tx.Exec(ctx, `UPDATE audio_processing_grants SET revoked_at=COALESCE(revoked_at,clock_timestamp()) WHERE job_id=$1`, in.JobID); err != nil {
		return out, err
	}
	var version string
	if err = tx.QueryRow(ctx, `SELECT processing_version FROM speech_jobs WHERE job_id=$1`, in.JobID).Scan(&version); err != nil {
		return out, err
	}
	grant, err = insertGrant(ctx, tx, audio, in.JobID, version, caller)
	if err != nil {
		return out, err
	}
	generation++
	event = speech.Digest([]byte("resume:" + grant))
	out = Resume{ResumeSubject, event, in.JobID, grant, generation}
	payload, _ := json.Marshal(out)
	_, err = tx.Exec(ctx, `UPDATE speech_jobs SET state='queued',authorization_failure=false,grant_generation=$2,generation=generation+1,lease_owner=NULL,lease_until=NULL,finished_at=NULL,failure_stage=NULL,failure_retryable=false WHERE job_id=$1`, in.JobID, generation)
	if err != nil {
		return out, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO audio_grant_resumes(owner_user_id,job_id,idempotency_key,old_grant_id,new_grant_id,event_id,generation)VALUES($1,$2,$3,$4,$5,$6,$7)`, owner, in.JobID, key, previous, grant, event, generation)
	if err != nil {
		return out, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO speech_outbox(event_id,job_id,subject,payload,payload_sha256)VALUES($1,$2,$3,$4,$5)`, event, in.JobID, ResumeSubject, payload, speech.Digest(payload))
	if err != nil {
		return out, err
	}
	return out, tx.Commit(ctx)
}

func (r *Registry) ValidateResume(ctx context.Context, in Resume) error {
	var valid bool
	err := r.DB.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM audio_grant_resumes r JOIN speech_jobs j USING(job_id) JOIN audio_processing_grants g ON g.grant_id=r.new_grant_id JOIN audio_source_versions s ON s.audio_id=g.audio_id WHERE r.event_id=$1 AND r.job_id=$2 AND r.new_grant_id=$3 AND r.generation=$4 AND j.grant_generation=r.generation AND j.cancel_requested_at IS NULL AND j.state IN('queued','running') AND g.revoked_at IS NULL AND s.tombstoned_at IS NULL)`, in.EventID, in.JobID, in.GrantID, in.Generation).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrDenied
	}
	return nil
}
