// Package delegation implements server-owned processing permissions. It does not
// trust message payloads as authority and never stores a user credential.
package delegation

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrDenied = errors.New("processing authorization denied")

// ErrRenewable identifies only expired/exhausted grants, never owner/caller/revoke errors.
var ErrRenewable = errors.New("processing authorization requires owner reauthorization")

const ResumeSubject = "speech.job.resume.v1"

type Source struct {
	AudioID, OwnerID, WorkspaceID, Key, Version, SHA256 string
	Size                                                int64
}
type Tuple struct{ GrantID, JobID, Version, AudioID, OwnerID, WorkspaceID string }
type Read struct {
	Tuple
	Source               Source
	Attempt, Fingerprint string
	Expires              time.Time
}
type Registry struct{ DB *pgxpool.Pool }
type contextKey struct{}

func WithTuple(ctx context.Context, t Tuple) context.Context {
	return context.WithValue(ctx, contextKey{}, t)
}
func FromContext(ctx context.Context) (Tuple, bool) {
	t, ok := ctx.Value(contextKey{}).(Tuple)
	return t, ok
}
func ID() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// IssueTx is called only by the verified upload transaction, with server-derived source/job.
func IssueTx(ctx context.Context, tx pgx.Tx, s Source, job, version, caller string) (string, error) {
	if s.AudioID == "" || s.OwnerID == "" || s.Key == "" || s.Version == "" || s.Version == "null" || caller == "" {
		return "", ErrDenied
	}
	if _, err := tx.Exec(ctx, `INSERT INTO audio_source_versions(audio_id,owner_user_id,workspace_id,object_key,version_id,sha256,byte_size) VALUES($1,$2,NULLIF($3,''),$4,$5,$6,$7)`, s.AudioID, s.OwnerID, s.WorkspaceID, s.Key, s.Version, s.SHA256, s.Size); err != nil {
		return "", err
	}
	return insertGrant(ctx, tx, s.AudioID, job, version, caller)
}
func insertGrant(ctx context.Context, tx pgx.Tx, audio, job, version, caller string) (string, error) {
	id, err := ID()
	if err != nil {
		return "", err
	}
	_, err = tx.Exec(ctx, `INSERT INTO audio_processing_grants(grant_id,job_id,audio_id,processing_version,caller_principal,created_at,not_after) VALUES($1,$2,$3,$4,$5,statement_timestamp(),statement_timestamp()+interval '24 hours')`, id, job, audio, version, caller)
	return id, err
}

// Current is used at the worker boundary, not to grant authority from an event.
func (r *Registry) Current(ctx context.Context, job, owner string) (Tuple, error) {
	var t Tuple
	err := r.DB.QueryRow(ctx, `SELECT g.grant_id,g.job_id,g.processing_version,g.audio_id,s.owner_user_id,COALESCE(s.workspace_id,'') FROM audio_processing_grants g JOIN audio_source_versions s USING(audio_id) JOIN speech_jobs j ON j.job_id=g.job_id WHERE g.job_id=$1 AND s.owner_user_id=$2 AND g.revoked_at IS NULL AND s.tombstoned_at IS NULL AND j.cancel_requested_at IS NULL`, job, owner).Scan(&t.GrantID, &t.JobID, &t.Version, &t.AudioID, &t.OwnerID, &t.WorkspaceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrDenied
	}
	return t, err
}

// Reserve validates identity before spending budget; SELECT FOR UPDATE serializes opens.
func (r *Registry) Reserve(ctx context.Context, t Tuple, caller, fingerprint string) (Read, error) {
	out := Read{Tuple: t, Fingerprint: fingerprint}
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback(ctx)
	var principal, state string
	var cancelled, tombstoned, revoked, available, live bool
	var count int
	err = tx.QueryRow(ctx, `SELECT s.object_key,s.version_id,s.sha256,s.byte_size,g.caller_principal,j.state,j.cancel_requested_at IS NOT NULL,s.tombstoned_at IS NOT NULL,g.revoked_at IS NOT NULL,g.not_after,g.not_after>clock_timestamp(),g.read_count,COALESCE(g.lease_until>clock_timestamp(),false)
 FROM audio_processing_grants g JOIN audio_source_versions s USING(audio_id) JOIN speech_jobs j ON j.job_id=g.job_id
 WHERE g.grant_id=$1 AND g.job_id=$2 AND g.processing_version=$3 AND g.audio_id=$4 AND s.owner_user_id=$5 AND COALESCE(s.workspace_id,'')=$6 AND j.audio_id=s.audio_id AND j.owner_user_id=s.owner_user_id AND j.processing_version=g.processing_version FOR UPDATE OF g,j,s`, t.GrantID, t.JobID, t.Version, t.AudioID, t.OwnerID, t.WorkspaceID).Scan(&out.Source.Key, &out.Source.Version, &out.Source.SHA256, &out.Source.Size, &principal, &state, &cancelled, &tombstoned, &revoked, &out.Expires, &available, &count, &live)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrDenied
	}
	if err != nil {
		return out, err
	}
	if caller != principal || fingerprint == "" || cancelled || tombstoned || revoked || (state != "queued" && state != "running") {
		return out, ErrDenied
	}
	if !available || count >= 20 {
		return out, ErrRenewable
	}
	if live {
		return out, ErrDenied
	}
	out.Source.AudioID = t.AudioID
	out.Source.OwnerID = t.OwnerID
	out.Source.WorkspaceID = t.WorkspaceID
	out.Attempt, err = ID()
	if err != nil {
		return out, err
	}
	// Expired reservations remain audit rows, closed when a replacement is admitted.
	if _, err = tx.Exec(ctx, `UPDATE audio_read_attempts SET ended_at=clock_timestamp() WHERE grant_id=$1 AND ended_at IS NULL`, t.GrantID); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `UPDATE audio_processing_grants SET read_count=read_count+1,active_attempt=$2,lease_fingerprint=$3,lease_until=clock_timestamp()+interval '30 seconds' WHERE grant_id=$1`, t.GrantID, out.Attempt, fingerprint); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audio_read_attempts(attempt_id,grant_id,fingerprint)VALUES($1,$2,$3)`, out.Attempt, t.GrantID, fingerprint); err != nil {
		return out, err
	}
	return out, tx.Commit(ctx)
}

// Check renews only a still-live fenced read, never expiry/revocation or budget.
func (r *Registry) Check(ctx context.Context, read Read, renew bool) error {
	var valid bool
	err := r.DB.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM audio_processing_grants g JOIN audio_source_versions s USING(audio_id) JOIN speech_jobs j ON j.job_id=g.job_id WHERE g.grant_id=$1 AND g.active_attempt=$2 AND g.lease_fingerprint=$3 AND g.lease_until>clock_timestamp() AND g.not_after>clock_timestamp() AND g.revoked_at IS NULL AND s.tombstoned_at IS NULL AND j.cancel_requested_at IS NULL AND j.state IN('queued','running'))`, read.GrantID, read.Attempt, read.Fingerprint).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrDenied
	}
	if !renew {
		return nil
	}
	tag, err := r.DB.Exec(ctx, `UPDATE audio_processing_grants SET lease_until=clock_timestamp()+interval '30 seconds' WHERE grant_id=$1 AND active_attempt=$2 AND lease_fingerprint=$3 AND lease_until>clock_timestamp() AND not_after>clock_timestamp() AND revoked_at IS NULL`, read.GrantID, read.Attempt, read.Fingerprint)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrDenied
	}
	return err
}
func (r *Registry) Release(ctx context.Context, read Read) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `UPDATE audio_processing_grants SET active_attempt=NULL,lease_until=NULL,lease_fingerprint=NULL WHERE grant_id=$1 AND active_attempt=$2 AND lease_fingerprint=$3`, read.GrantID, read.Attempt, read.Fingerprint); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE audio_read_attempts SET ended_at=COALESCE(ended_at,clock_timestamp()) WHERE attempt_id=$1 AND fingerprint=$2`, read.Attempt, read.Fingerprint); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (r *Registry) Revoke(ctx context.Context, audio, owner, grant string) error {
	tag, err := r.DB.Exec(ctx, `UPDATE audio_processing_grants g SET revoked_at=COALESCE(g.revoked_at,clock_timestamp()) FROM audio_source_versions s WHERE g.audio_id=s.audio_id AND s.audio_id=$1 AND s.owner_user_id=$2 AND g.grant_id=$3`, audio, owner, grant)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrDenied
	}
	return err
}
