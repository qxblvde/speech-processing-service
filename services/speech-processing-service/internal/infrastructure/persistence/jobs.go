package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrConflict       = errors.New("job request conflicts with existing processing version")
	ErrLeaseLost      = errors.New("speech job lease lost or cancelled")
	ErrNotFound       = errors.New("speech job not found")
	ErrStageExhausted = errors.New("speech stage attempt budget exhausted")
	ErrNotDue         = errors.New("speech stage retry is not due")
)

type Repository struct{ DB *pgxpool.Pool }
type JobRecord struct {
	Job               app.Job
	State             string
	Generation        int64
	LeaseOwner        string
	LeaseUntil        *time.Time
	CancelRequestedAt *time.Time
	AcceptedAt        time.Time
	StartedAt         *time.Time
	FinishedAt        *time.Time
	Artifact          *app.ArtifactRef
	Preview           *app.Processed
	FailureStage      string
	Retryable         bool
}
type Lease struct {
	Job        app.Job
	Worker     string
	Generation int64
}

func DedupKey(j app.Job) string {
	b, _ := json.Marshal([]string{j.RecordingID, j.Access.OwnerUserID, j.ProcessingVersion})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// CreateTx permits the ingest/outbox transaction to create a job atomically.
// Same version/options are stable; changing engine/config requires a new version.
func CreateTx(ctx context.Context, tx pgx.Tx, j app.Job) (app.Job, error) {
	if err := j.Validate(); err != nil {
		return app.Job{}, err
	}
	b, err := json.Marshal(j)
	if err != nil {
		return app.Job{}, err
	}
	if len(b) > 65536 {
		return app.Job{}, ErrConflict
	}
	_, err = tx.Exec(ctx, `INSERT INTO speech_jobs(job_id,dedup_key,audio_id,owner_user_id,processing_version,request)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(dedup_key) DO NOTHING`, j.ID, DedupKey(j), j.RecordingID, j.Access.OwnerUserID, j.ProcessingVersion, b)
	if err != nil {
		return app.Job{}, err
	}
	var existing app.Job
	var stored []byte
	if err = tx.QueryRow(ctx, `SELECT request FROM speech_jobs WHERE dedup_key=$1 FOR UPDATE`, DedupKey(j)).Scan(&stored); err != nil {
		return app.Job{}, err
	}
	if err = json.Unmarshal(stored, &existing); err != nil {
		return app.Job{}, err
	}
	// Trace/event IDs may differ on retransmission; original causal context wins.
	a, bj := existing, j
	a.ID = ""
	bj.ID = ""
	a.TraceID = ""
	bj.TraceID = ""
	a.CausationID = ""
	bj.CausationID = ""
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(bj)
	if string(x) != string(y) {
		return app.Job{}, ErrConflict
	}
	return existing, nil
}
func (r *Repository) Create(ctx context.Context, j app.Job) (app.Job, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return app.Job{}, err
	}
	defer tx.Rollback(ctx)
	j, err = CreateTx(ctx, tx, j)
	if err != nil {
		return app.Job{}, err
	}
	return j, tx.Commit(ctx)
}

func (r *Repository) GetForOwner(ctx context.Context, id, owner string) (JobRecord, error) {
	var out JobRecord
	var request, artifact, preview []byte
	err := r.DB.QueryRow(ctx, `SELECT request,state,generation,COALESCE(lease_owner,''),lease_until,cancel_requested_at,
 accepted_at,processing_started_at,finished_at,artifact,preview,COALESCE(failure_stage,''),failure_retryable
 FROM speech_jobs WHERE job_id=$1 AND owner_user_id=$2`, id, owner).Scan(&request, &out.State, &out.Generation, &out.LeaseOwner, &out.LeaseUntil, &out.CancelRequestedAt, &out.AcceptedAt, &out.StartedAt, &out.FinishedAt, &artifact, &preview, &out.FailureStage, &out.Retryable)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrNotFound
	}
	if err != nil {
		return out, err
	}
	if err = json.Unmarshal(request, &out.Job); err != nil {
		return out, err
	}
	if artifact != nil {
		out.Artifact = new(app.ArtifactRef)
		if err = json.Unmarshal(artifact, out.Artifact); err != nil {
			return out, err
		}
	}
	if preview != nil {
		out.Preview = new(app.Processed)
		if err = json.Unmarshal(preview, out.Preview); err != nil {
			return out, err
		}
	}
	return out, nil
}

func (r *Repository) Acquire(ctx context.Context, id, worker string, ttl time.Duration) (Lease, error) {
	var l Lease
	l.Worker = worker
	if worker == "" || ttl <= 0 {
		return l, ErrLeaseLost
	}
	var request []byte
	err := r.DB.QueryRow(ctx, `UPDATE speech_jobs SET state='running',generation=generation+1,lease_owner=$2,
 lease_until=clock_timestamp()+$3*interval '1 millisecond',processing_started_at=COALESCE(processing_started_at,clock_timestamp())
 WHERE job_id=$1 AND cancel_requested_at IS NULL AND (state='queued' OR (state='running' AND lease_until<=clock_timestamp()))
 RETURNING request,generation`, id, worker, ttl.Milliseconds()).Scan(&request, &l.Generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, ErrLeaseLost
	}
	if err != nil {
		return l, err
	}
	err = json.Unmarshal(request, &l.Job)
	return l, err
}
func (r *Repository) Heartbeat(ctx context.Context, l Lease, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrLeaseLost
	}
	tag, err := r.DB.Exec(ctx, `UPDATE speech_jobs SET lease_until=clock_timestamp()+$4*interval '1 millisecond'
 WHERE job_id=$1 AND generation=$2 AND lease_owner=$3 AND state='running' AND lease_until>clock_timestamp() AND cancel_requested_at IS NULL`, l.Job.ID, l.Generation, l.Worker, ttl.Milliseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}
	return nil
}

// ProcessingElapsed uses the DB clock and the immutable first processing start;
// a new generation never receives a fresh whole-job timeout budget.
func (r *Repository) ProcessingElapsed(ctx context.Context, l Lease) (time.Duration, error) {
	var seconds float64
	err := r.DB.QueryRow(ctx, `SELECT GREATEST(0,EXTRACT(EPOCH FROM (clock_timestamp()-processing_started_at)))::double precision
 FROM speech_jobs WHERE job_id=$1 AND generation=$2 AND lease_owner=$3
 AND state='running' AND lease_until>clock_timestamp() AND cancel_requested_at IS NULL`, l.Job.ID, l.Generation, l.Worker).Scan(&seconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrLeaseLost
	}
	if err != nil {
		return 0, err
	}
	// Saturate well beyond the maximum six-hour budget to avoid duration
	// overflow for arbitrarily old rows while still reporting expiry.
	return time.Duration(min(seconds, 24*60*60) * float64(time.Second)), nil
}

// LockLease fences every stage/terminal commit, including work from an old
// worker whose inference survived a lost lease or a cancellation request.
func LockLease(ctx context.Context, tx pgx.Tx, l Lease) error {
	var ok bool
	err := tx.QueryRow(ctx, `SELECT true FROM speech_jobs WHERE job_id=$1 AND generation=$2 AND lease_owner=$3
 AND state='running' AND lease_until>clock_timestamp() AND cancel_requested_at IS NULL FOR UPDATE`, l.Job.ID, l.Generation, l.Worker).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}
	return err
}

func CompleteTx(ctx context.Context, tx pgx.Tx, l Lease, p app.Processed) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if err := LockLease(ctx, tx, l); err != nil {
		return err
	}
	a, _ := json.Marshal(p.Artifact)
	preview, _ := json.Marshal(p)
	_, err := tx.Exec(ctx, `UPDATE speech_jobs SET state='completed',artifact=$2,preview=$3,finished_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL,failure_stage=NULL,failure_retryable=false WHERE job_id=$1`, l.Job.ID, a, preview)
	return err
}
func (r *Repository) Complete(ctx context.Context, l Lease, p app.Processed) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = CompleteTx(ctx, tx, l, p); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func FailTx(ctx context.Context, tx pgx.Tx, l Lease, stage app.Stage, retryable bool) error {
	if err := LockLease(ctx, tx, l); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE speech_jobs SET state='failed',finished_at=clock_timestamp(),failure_stage=$2,failure_retryable=$3,lease_owner=NULL,lease_until=NULL WHERE job_id=$1`, l.Job.ID, string(stage), retryable)
	return err
}
func (r *Repository) Fail(ctx context.Context, l Lease, stage app.Stage, retryable bool) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = FailTx(ctx, tx, l, stage, retryable); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (r *Repository) Release(ctx context.Context, l Lease) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = LockLease(ctx, tx, l); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE speech_jobs SET state='queued',lease_owner=NULL,lease_until=NULL WHERE job_id=$1`, l.Job.ID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repository) Cancel(ctx context.Context, id, owner string) error {
	tag, err := r.DB.Exec(ctx, `UPDATE speech_jobs SET
 cancel_requested_at=COALESCE(cancel_requested_at,statement_timestamp()),
 cancel_acknowledged_at=CASE WHEN state='queued' THEN statement_timestamp() ELSE cancel_acknowledged_at END,
 finished_at=CASE WHEN state='queued' THEN statement_timestamp() ELSE finished_at END,
 state=CASE WHEN state='queued' THEN 'cancelled' ELSE state END
 WHERE job_id=$1 AND owner_user_id=$2 AND state IN ('queued','running')`, id, owner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		_, err = r.GetForOwner(ctx, id, owner)
	}
	return err
}

// AcknowledgeCancel is called only after active work is joined and cleanup
// registered. Expired/cancelled running jobs can also be recovered this way.
func (r *Repository) AcknowledgeCancel(ctx context.Context, l Lease) error {
	tag, err := r.DB.Exec(ctx, `UPDATE speech_jobs SET state='cancelled',cancel_acknowledged_at=clock_timestamp(),
 finished_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL
 WHERE job_id=$1 AND generation=$2 AND lease_owner=$3 AND state='running' AND cancel_requested_at IS NOT NULL`, l.Job.ID, l.Generation, l.Worker)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}
	return nil
}
