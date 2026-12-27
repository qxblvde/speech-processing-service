package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"time"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/jackc/pgx/v5"
)

var ErrDeliveryExhausted = errors.New("speech delivery budget exhausted")

type Publisher interface {
	Publish(context.Context, string, string, []byte) error
}
type Delivery struct {
	Repository *p.Repository
	Publisher  Publisher
	fault      func(string) error
}

func enqueue(ctx context.Context, tx pgx.Tx, job, id, subject string, payload []byte) error {
	if len(payload) == 0 || len(payload) > MaxEnvelope || id == "" {
		return p.ErrConflict
	}
	hash := digest(payload)
	_, err := tx.Exec(ctx, `INSERT INTO speech_outbox(event_id,job_id,subject,payload,payload_sha256)VALUES($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING`, id, job, subject, payload, hash)
	if err != nil {
		return err
	}
	var stored, sub, jobID string
	if err = tx.QueryRow(ctx, `SELECT payload_sha256,subject,job_id FROM speech_outbox WHERE event_id=$1`, id).Scan(&stored, &sub, &jobID); err != nil {
		return err
	}
	if stored != hash || sub != subject || jobID != job {
		return p.ErrConflict
	}
	return nil
}
func (d *Delivery) Submit(ctx context.Context, j app.Job) (app.Job, error) {
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return app.Job{}, err
	}
	defer tx.Rollback(ctx)
	j, err = p.CreateTx(ctx, tx, j)
	if err != nil {
		return app.Job{}, err
	}
	request := Request{Subject: Requested, EventID: EventID(j.ID, "request"), Job: j}
	payload, err := encode(request)
	if err != nil {
		return app.Job{}, err
	}
	if err = enqueue(ctx, tx, j.ID, request.EventID, Requested, payload); err != nil {
		return app.Job{}, err
	}
	return j, tx.Commit(ctx)
}
func (d *Delivery) hit(point string) error {
	if d.fault != nil {
		return d.fault(point)
	}
	return nil
}

// DispatchOnce holds a bounded row lock through the broker acknowledgement.
// A crash after PubAck leaves the row pending; stable Nats-Msg-Id and consumers'
// inboxes handle replay. After 32 outages publication pauses visibly in DLQ;
// ResumePublication provides an explicit new bounded recovery budget.
func (d *Delivery) DispatchOnce(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Publication can consume its entire deadline (or parent shutdown). Reserve
	// a separate bounded DB context so that failure still spends an attempt.
	publicationParent := ctx
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var id, job, subject string
	var payload []byte
	var attempts int
	err = tx.QueryRow(ctx, `SELECT event_id,job_id,subject,payload,publish_attempts FROM speech_outbox
 WHERE published_at IS NULL AND next_attempt_at<=clock_timestamp() ORDER BY created_at,event_id FOR UPDATE SKIP LOCKED LIMIT 1`).Scan(&id, &job, &subject, &payload, &attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = d.hit("before_publish"); err != nil {
		return true, err
	}
	release, gateErr := workspacecleanup.JobGate(ctx, d.Repository.DB, job)
	if gateErr != nil {
		return true, gateErr
	}
	defer release()
	publicationParent = workspacecleanup.WithPublisher(publicationParent, d.Repository.DB, job)
	publication, stopPublication := context.WithTimeout(publicationParent, 5*time.Second)
	pubErr := d.Publisher.Publish(publication, id, subject, payload)
	stopPublication()
	// pgx does not bind the transaction lifetime to Begin's context. A fresh
	// result budget also covers a slow initial DB query plus a full PubAck wait.
	persist, stopPersist := context.WithTimeout(context.WithoutCancel(publicationParent), 3*time.Second)
	defer stopPersist()
	ctx = persist
	if pubErr == nil {
		if err = d.hit("after_publish"); err != nil {
			return true, err
		}
		_, err = tx.Exec(ctx, `UPDATE speech_outbox SET published_at=clock_timestamp(),publish_attempts=publish_attempts+1,last_reason='' WHERE event_id=$1`, id)
	} else {
		attempts++
		backoff := time.Duration(min(attempts*attempts, 60)) * time.Second
		_, err = tx.Exec(ctx, `UPDATE speech_outbox SET publish_attempts=$2,last_reason=CASE WHEN $2>=32 THEN 'publish_exhausted' ELSE 'broker_unavailable' END,
 next_attempt_at=CASE WHEN $2<32 THEN clock_timestamp()+$3*interval '1 millisecond' END WHERE event_id=$1`, id, attempts, backoff.Milliseconds())
		if err == nil && attempts >= 32 {
			err = deadLetter(ctx, tx, id, job, subject, digest(payload), "delivery_exhausted")
		}
	}
	if err != nil {
		return true, err
	}
	if err = tx.Commit(ctx); err != nil {
		return true, err
	}
	return true, pubErr
}
func (d *Delivery) ResumePublication(ctx context.Context, id string) error {
	_, err := d.Repository.DB.Exec(ctx, `UPDATE speech_outbox SET publish_attempts=0,next_attempt_at=clock_timestamp(),last_reason='' WHERE event_id=$1 AND published_at IS NULL AND last_reason='publish_exhausted'`, id)
	return err
}
func (d *Delivery) startDelivery(ctx context.Context, l p.Lease, r Request, hash string) error {
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = p.LockLease(ctx, tx, l); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO speech_inbox(event_id,job_id,payload_sha256)VALUES($1,$2,$3)ON CONFLICT(event_id)DO NOTHING`, r.EventID, l.Job.ID, hash)
	if err != nil {
		return err
	}
	var oldHash, job string
	var count int
	if err = tx.QueryRow(ctx, `SELECT payload_sha256,job_id,delivery_count FROM speech_inbox WHERE event_id=$1 FOR UPDATE`, r.EventID).Scan(&oldHash, &job, &count); err != nil {
		return err
	}
	if oldHash != hash || job != l.Job.ID {
		return p.ErrConflict
	}
	if count >= 32 {
		return ErrDeliveryExhausted
	}
	_, err = tx.Exec(ctx, `UPDATE speech_inbox SET delivery_count=delivery_count+1,updated_at=clock_timestamp() WHERE event_id=$1`, r.EventID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (d *Delivery) commitSuccess(ctx context.Context, l p.Lease, id string, result app.Processed) error {
	e, err := completionEvent(l.Job, result)
	if err != nil {
		return err
	}
	payload, err := encode(e)
	if err != nil {
		return err
	}
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = p.CompleteTx(ctx, tx, l, result); err != nil {
		return err
	}
	if err = enqueue(ctx, tx, l.Job.ID, e.ID, Ready, payload); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE speech_inbox SET state='completed',updated_at=clock_timestamp() WHERE event_id=$1 AND job_id=$2`, id, l.Job.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return p.ErrConflict
	}
	if err = d.hit("before_terminal_commit"); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	return d.hit("after_terminal_commit")
}
func (d *Delivery) commitFailure(ctx context.Context, l p.Lease, id string, stage app.Stage, cause error) error {
	e := failureEvent(l.Job, stage, cause)
	payload, err := encode(e)
	if err != nil {
		return err
	}
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = p.FailTx(ctx, tx, l, stage, false); err != nil {
		return err
	}
	if errors.Is(cause, delegation.ErrRenewable) {
		if _, err = tx.Exec(ctx, `UPDATE speech_jobs SET authorization_failure=true WHERE job_id=$1`, l.Job.ID); err != nil {
			return err
		}
		if err = closeRunningStages(ctx, tx, l.Job.ID, p.ReasonAuthorization); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE speech_inbox SET state='failed',updated_at=clock_timestamp() WHERE event_id=$1`, id); err != nil {
			return err
		}
		// Resumable authorization failure is visible in owner job status, not
		// a final downstream failure with a permanently deduplicated event ID.
		return tx.Commit(ctx)
	}
	if err = closeRunningStages(ctx, tx, l.Job.ID, failureReason(stage, cause)); err != nil {
		return err
	}
	if err = enqueue(ctx, tx, l.Job.ID, e.ID, Failed, payload); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE speech_inbox SET state='failed',updated_at=clock_timestamp() WHERE event_id=$1`, id)
	if err != nil {
		return err
	}
	if err = deadLetter(ctx, tx, id, l.Job.ID, Requested, digest([]byte(l.Job.ID)), "processing_failed"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func deadLetter(ctx context.Context, tx pgx.Tx, eventID, job, subject, hash, reason string) error {
	_, err := tx.Exec(ctx, `INSERT INTO speech_dead_letters(id,event_id,job_id,subject,payload_sha256,reason)VALUES($1,NULLIF($2,''),NULLIF($3,''),$4,$5,$6)ON CONFLICT(id)DO NOTHING`, digest([]byte(subject+":"+hash+":"+reason)), eventID, job, subject, hash, reason)
	return err
}
func (d *Delivery) poison(ctx context.Context, subject string, payload []byte, reason string) error {
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = deadLetter(ctx, tx, "", "", subject, digest(payload), reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Recover repairs missing dispatches and terminal events in bounded batches.
// This also recovers broker retention expiry/stream loss from authoritative DB.
func (d *Delivery) Recover(ctx context.Context, limit int) error {
	if limit < 1 || limit > 100 {
		return p.ErrConflict
	}
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Rows with an already-pending or recently-published request need no repair.
	// Excluding them lets later batches reach expired leases and terminal jobs.
	rows, err := tx.Query(ctx, `SELECT request,state,preview FROM speech_jobs j WHERE
 (((state='queued' AND accepted_at<clock_timestamp()-interval '60 seconds') OR
   (state='running' AND lease_until<=clock_timestamp())) AND
  (cancel_requested_at IS NOT NULL OR
   NOT EXISTS(SELECT 1 FROM speech_outbox o WHERE o.job_id=j.job_id AND o.subject='speech.job.requested.v2') OR
   EXISTS(SELECT 1 FROM speech_outbox o WHERE o.job_id=j.job_id AND o.subject='speech.job.requested.v2' AND o.published_at<clock_timestamp()-interval '60 seconds'))) OR
 (state IN('completed','failed','cancelled') AND NOT authorization_failure AND NOT EXISTS(SELECT 1 FROM speech_outbox o WHERE o.job_id=j.job_id AND o.subject IN('speech.transcript.ready.v2','speech.transcript.failed.v2')))
 ORDER BY (cancel_requested_at IS NOT NULL) DESC,accepted_at,job_id FOR UPDATE SKIP LOCKED LIMIT $1`, limit)
	if err != nil {
		return err
	}
	type pending struct {
		j       app.Job
		state   string
		preview []byte
	}
	var items []pending
	for rows.Next() {
		var b, pv []byte
		var state string
		if err = rows.Scan(&b, &state, &pv); err != nil {
			rows.Close()
			return err
		}
		var j app.Job
		if err = json.Unmarshal(b, &j); err != nil {
			rows.Close()
			return err
		}
		items = append(items, pending{j, state, pv})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, item := range items {
		j := item.j
		if item.state == "queued" || item.state == "running" {
			// An expired cancelled owner cannot resume stages or publish output.
			var cancelled bool
			if err = tx.QueryRow(ctx, `SELECT cancel_requested_at IS NOT NULL FROM speech_jobs WHERE job_id=$1`, j.ID).Scan(&cancelled); err != nil {
				return err
			}
			if cancelled {
				_, err = tx.Exec(ctx, `UPDATE speech_jobs SET state='cancelled',cancel_acknowledged_at=clock_timestamp(),finished_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL WHERE job_id=$1`, j.ID)
				if err != nil {
					return err
				}
				if err = closeRunningStages(ctx, tx, j.ID, p.ReasonCancelled); err != nil {
					return err
				}
				if _, err = tx.Exec(ctx, `UPDATE speech_inbox SET state='failed',updated_at=clock_timestamp() WHERE job_id=$1`, j.ID); err != nil {
					return err
				}
				e := failureEvent(j, app.StageInput, context.Canceled)
				b, _ := encode(e)
				if err = enqueue(ctx, tx, j.ID, e.ID, Failed, b); err != nil {
					return err
				}
				continue
			}
			r := Request{Subject: Requested, EventID: EventID(j.ID, "request"), Job: j}
			b, err := encode(r)
			if err != nil {
				return err
			}
			if err = enqueue(ctx, tx, j.ID, r.EventID, Requested, b); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE speech_outbox SET published_at=NULL,next_attempt_at=clock_timestamp(),publish_attempts=0,last_reason='' WHERE event_id=$1 AND published_at<clock_timestamp()-interval '60 seconds'`, r.EventID)
			if err != nil {
				return err
			}
		} else {
			var e event
			if item.state == "completed" {
				var result app.Processed
				if err = json.Unmarshal(item.preview, &result); err != nil {
					return err
				}
				e, err = completionEvent(j, result)
				if err != nil {
					return err
				}
			} else {
				cause := errors.New("terminal failure")
				if item.state == "cancelled" {
					cause = context.Canceled
				}
				e = failureEvent(j, app.StageEngine, cause)
			}
			b, err := encode(e)
			if err != nil {
				return err
			}
			if err = enqueue(ctx, tx, j.ID, e.ID, e.Subject, b); err != nil {
				return err
			}
		}
	}
	return tx.Commit(ctx)
}
