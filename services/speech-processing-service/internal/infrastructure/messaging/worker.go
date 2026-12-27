package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/DictAI/Microservices/contracts/speech/delegation"
	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
)

type Processor interface {
	Process(context.Context, app.Job) (app.Processed, error)
}
type WorkerConfig struct {
	ID                              string
	Workers                         int
	LeaseTTL, Heartbeat, RetryDelay time.Duration
	Ready                           func() bool
}
type Worker struct {
	Broker   *Broker
	Delivery *Delivery
	Factory  func(p.Lease) (Processor, error)
	Config   WorkerConfig
	Grants   *delegation.Registry
	fault    func(string) error
}

func (w *Worker) validate() error {
	c := w.Config
	if w.Broker == nil || w.Delivery == nil || w.Delivery.Repository == nil || w.Factory == nil || c.ID == "" || c.Workers < 1 || c.Workers > 16 || c.Ready == nil || c.Heartbeat <= 0 || c.Heartbeat > 10*time.Second || c.LeaseTTL < 3*c.Heartbeat || w.Broker.AckWait < 3*c.Heartbeat || c.RetryDelay <= 0 {
		return errors.New("invalid speech worker configuration")
	}
	return nil
}
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func (w *Worker) hit(point string) error {
	if w.fault != nil {
		return w.fault(point)
	}
	return nil
}
func (w *Worker) Run(ctx context.Context) error {
	if err := w.validate(); err != nil {
		return err
	}
	var group sync.WaitGroup
	group.Add(1)
	go func() {
		defer group.Done()
		for ctx.Err() == nil {
			_, _ = w.Delivery.DispatchOnce(ctx)
			_ = w.Delivery.Recover(ctx, 100)
			if !pause(ctx, 500*time.Millisecond) {
				return
			}
		}
	}()
	for i := 0; i < w.Config.Workers; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for ctx.Err() == nil {
				if err := w.Once(ctx); err != nil {
					if !pause(ctx, w.Config.RetryDelay) {
						return
					}
				}
			}
		}()
	}
	group.Wait()
	return ctx.Err()
}
func (w *Worker) Once(ctx context.Context) error {
	if err := w.validate(); err != nil {
		return err
	}
	if !w.Config.Ready() {
		return app.ErrRuntimeNotReady
	}
	if w.Broker.ResumeSubscription != nil {
		messages, e := w.Broker.ResumeSubscription.Fetch(1, nats.MaxWait(10*time.Millisecond))
		if e == nil && len(messages) > 0 {
			return w.handle(ctx, messages[0])
		}
		if e != nil && !errors.Is(e, nats.ErrTimeout) {
			return e
		}
	}
	fetch, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	messages, err := w.Broker.Subscription.Fetch(1, nats.Context(fetch))
	if err != nil {
		return err
	}
	return w.handle(ctx, messages[0])
}
func (w *Worker) handle(ctx context.Context, m *nats.Msg) error {
	var r Request
	var err error
	if m.Subject == delegation.ResumeSubject {
		r, err = w.resumeRequest(ctx, m.Data)
	} else {
		r, err = decodeRequest(m.Data)
	}
	if errors.Is(err, delegation.ErrDenied) {
		return m.AckSync(nats.Context(ctx))
	}
	if err != nil {
		if err = w.Delivery.poison(ctx, m.Subject, m.Data, "malformed"); err != nil {
			return err
		}
		return m.Term(nats.Context(ctx))
	}
	repository := w.Delivery.Repository
	record, err := repository.GetForOwner(ctx, r.Job.ID, r.Job.Access.OwnerUserID)
	if errors.Is(err, p.ErrNotFound) {
		if err = w.Delivery.poison(ctx, m.Subject, m.Data, "conflict"); err != nil {
			return err
		}
		return m.Term(nats.Context(ctx))
	}
	if err != nil {
		return err
	}
	a, _ := json.Marshal(record.Job)
	b, _ := json.Marshal(r.Job)
	if string(a) != string(b) {
		if err = w.Delivery.poison(ctx, m.Subject, m.Data, "conflict"); err != nil {
			return err
		}
		return m.Term(nats.Context(ctx))
	}
	if w.Grants != nil && m.Subject != delegation.ResumeSubject {
		t, e := w.Grants.Current(ctx, r.Job.ID, r.Job.Access.OwnerUserID)
		if e != nil {
			return e
		}
		if r.Delegation == nil || r.Delegation.Version != "1" || r.Delegation.GrantID != t.GrantID {
			return m.Term(nats.Context(ctx))
		}
	}
	if record.State == "completed" || record.State == "failed" || record.State == "cancelled" {
		if err = w.Delivery.Recover(ctx, 100); err != nil {
			return err
		}
		return m.AckSync(nats.Context(ctx))
	}
	l, err := repository.Acquire(ctx, r.Job.ID, w.Config.ID, w.Config.LeaseTTL)
	if errors.Is(err, p.ErrLeaseLost) {
		return m.NakWithDelay(w.Config.RetryDelay, nats.Context(ctx))
	}
	if err != nil {
		return err
	}
	canonical, _ := encode(r)
	if err = w.Delivery.startDelivery(ctx, l, r, digest(canonical)); err != nil {
		if errors.Is(err, ErrDeliveryExhausted) {
			if err = w.Delivery.commitFailure(ctx, l, r.EventID, app.StageEngine, err); err != nil {
				return err
			}
			return m.AckSync(nats.Context(ctx))
		}
		return err
	}
	processor, err := w.Factory(l)
	if err != nil {
		_ = repository.Release(ctx, l)
		return err
	}
	// Parent shutdown and lost broker/DB heartbeat interrupt work without turning
	// a recoverable worker loss into a permanent user cancellation.
	run, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	heartbeatDone := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(w.Config.Heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				cancel(ErrWorkerInterrupted)
				heartbeatDone <- ctx.Err()
				return
			case <-run.Done():
				heartbeatDone <- nil
				return
			case <-ticker.C:
				ping, stop := context.WithTimeout(run, min(3*time.Second, w.Config.Heartbeat))
				err := repository.Heartbeat(ping, l, w.Config.LeaseTTL)
				if err == nil {
					err = m.InProgress(nats.Context(ping))
				}
				stop()
				if err != nil {
					if run.Err() != nil {
						heartbeatDone <- nil
						return
					}
					cancel(ErrWorkerInterrupted)
					heartbeatDone <- err
					return
				}
			}
		}
	}()
	result, processErr := processor.Process(run, l.Job)
	cancel(ErrWorkerInterrupted)
	heartbeatErr := <-heartbeatDone
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	current, readErr := repository.GetForOwner(cleanup, l.Job.ID, l.Job.Access.OwnerUserID)
	if readErr != nil {
		return readErr
	}
	if current.CancelRequestedAt != nil {
		if err = w.Delivery.commitCancel(cleanup, l, r.EventID); err != nil {
			return err
		}
		return m.AckSync(nats.Context(cleanup))
	}
	if ctx.Err() != nil {
		_ = repository.Release(cleanup, l)
		return ctx.Err()
	}
	if heartbeatErr != nil {
		return heartbeatErr
	}
	if errors.Is(processErr, context.DeadlineExceeded) {
		processErr = stageFailure(app.StageTimeout, processErr, false)
	}
	if processErr != nil {
		var failure *app.StageError
		if errors.As(processErr, &failure) && failure.Retryable {
			if err = repository.Release(cleanup, l); err != nil {
				return err
			}
			return m.NakWithDelay(w.Config.RetryDelay, nats.Context(cleanup))
		}
		stage := app.StageEngine
		if failure != nil {
			stage = failure.Stage
		}
		if err = w.Delivery.commitFailure(cleanup, l, r.EventID, stage, processErr); err != nil {
			return err
		}
	} else {
		if err = w.Delivery.commitSuccess(cleanup, l, r.EventID, result); err != nil {
			return err
		}
	}
	if err = w.hit("before_ack"); err != nil {
		return err
	}
	if err = m.AckSync(nats.Context(cleanup)); err != nil {
		return err
	}
	return w.hit("after_ack")
}
func (d *Delivery) commitCancel(ctx context.Context, l p.Lease, eventID string) error {
	tx, err := d.Repository.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE speech_jobs SET state='cancelled',cancel_acknowledged_at=clock_timestamp(),finished_at=clock_timestamp(),lease_owner=NULL,lease_until=NULL
 WHERE job_id=$1 AND generation=$2 AND lease_owner=$3 AND state='running' AND cancel_requested_at IS NOT NULL`, l.Job.ID, l.Generation, l.Worker)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return p.ErrLeaseLost
	}
	if err = closeRunningStages(ctx, tx, l.Job.ID, p.ReasonCancelled); err != nil {
		return err
	}
	e := failureEvent(l.Job, app.StageInput, context.Canceled)
	payload, err := encode(e)
	if err != nil {
		return err
	}
	if err = enqueue(ctx, tx, l.Job.ID, e.ID, Failed, payload); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE speech_inbox SET state='failed',updated_at=clock_timestamp() WHERE event_id=$1`, eventID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func closeRunningStages(ctx context.Context, tx pgx.Tx, job string, reason p.FailureReason) error {
	if _, err := tx.Exec(ctx, `UPDATE speech_job_stages SET state='failed',finished_at=clock_timestamp(),retryable=false,next_attempt_at=NULL WHERE job_id=$1 AND state='running'`, job); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE speech_stage_attempts SET state='failed',reason=$2,finished_at=clock_timestamp(),retryable=false,next_attempt_at=NULL WHERE job_id=$1 AND state='running'`, job, string(reason))
	return err
}
