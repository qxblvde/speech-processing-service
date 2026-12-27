package activation

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"time"
)

type DeliveryError struct{ Retryable, Uncertain bool }

func (e *DeliveryError) Error() string { return "SMTP delivery failed" }

type Sender interface {
	Deliver(context.Context, string, string, string) error
}
type Worker struct {
	Store  *Store
	Sender Sender
	Fault  func(string) error
}

func (w *Worker) hit(point string) error {
	if w.Fault != nil {
		return w.Fault(point)
	}
	return nil
}

// Step owns session locks through SMTP and the outcome update. An orphaned
// sending record is uncertain, never automatically replayed after a crash.
func (w *Worker) Step(ctx context.Context) error {
	if err := w.Store.ready(); err != nil {
		return err
	}
	if w.Sender == nil {
		return errors.New("activation sender unavailable")
	}
	cfg := w.Store.config()
	conn, err := w.Store.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var id, user string
	err = conn.QueryRowContext(ctx, `SELECT c.challenge_id,c.user_id::text FROM email_activation_outbox o JOIN email_activation_challenges c USING(challenge_id) WHERE o.state='sending' OR (o.state='pending' AND o.next_attempt_at<=clock_timestamp()) ORDER BY o.next_attempt_at,c.challenge_id LIMIT 1`).Scan(&id, &user)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	// Lock order matches Register/Verify/Resend and account deletion.
	var lifecycle, challenge bool
	if err = conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock_shared(hashtextextended('account-sql:'||$1,0))`, user).Scan(&lifecycle); err != nil || !lifecycle {
		return err
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, e := conn.ExecContext(release, `SELECT pg_advisory_unlock_shared(hashtextextended('account-sql:'||$1,0))`, user); e != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	if err = conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended('activation:'||$1,0))`, user).Scan(&challenge); err != nil || !challenge {
		return err
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, e := conn.ExecContext(release, `SELECT pg_advisory_unlock(hashtextextended('activation:'||$1,0))`, user); e != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	var state, email, key string
	var payload []byte
	var attempts int
	var valid bool
	var expires time.Time
	var lifetime float64
	err = conn.QueryRowContext(ctx, `SELECT o.state,c.email,c.key_id,o.payload,o.attempts,
 c.current AND c.state='pending' AND c.attempts<$2 AND c.expires_at>clock_timestamp() AND u.email_verified_at IS NULL AND account_live(c.user_id::text) AND a.state='pending' AND a.expires_at>clock_timestamp() AND a.challenge_id=c.challenge_id,c.expires_at,extract(epoch FROM least(c.expires_at,a.expires_at)-clock_timestamp())
 FROM email_activation_outbox o JOIN email_activation_challenges c USING(challenge_id) JOIN users u ON u.user_id=c.user_id JOIN email_registration_attempts a ON a.registration_id=c.registration_id WHERE c.challenge_id=$1`, id, cfg.MaxAttempts).Scan(&state, &email, &key, &payload, &attempts, &valid, &expires, &lifetime)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	finish := func(state, reason string) error {
		persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_, e := conn.ExecContext(persist, `UPDATE email_activation_outbox SET state=$2,reason=$3,payload=CASE WHEN $2='pending' THEN payload ELSE NULL END,
  next_attempt_at=clock_timestamp()+make_interval(secs=>$4::integer),
  finished_at=CASE WHEN $2='pending' THEN NULL ELSE clock_timestamp() END WHERE challenge_id=$1`, id, state, reason, backoff(cfg, attempts+1))
		return e
	}
	if state == "sending" {
		return finish("uncertain", "interrupted_send")
	}
	if state != "pending" {
		return nil
	}
	if !valid {
		return finish("suppressed", "challenge_inactive")
	}
	if attempts >= cfg.SMTPAttempts {
		return finish("failed", "retry_exhausted")
	}
	code, err := w.Store.Keys.Open(key, user, email, id, payload)
	if err != nil {
		return finish("failed", "payload_unavailable")
	}
	// Commit the attempt BEFORE contacting SMTP. Failure after this point never
	// permits another worker to guess whether an email was already accepted.
	if _, err = conn.ExecContext(ctx, `UPDATE email_activation_outbox SET state='sending',attempts=attempts+1 WHERE challenge_id=$1`, id); err != nil {
		return err
	}
	if err = w.hit("before_smtp"); err != nil {
		return err
	}
	body := fmt.Sprintf("Your Sobrano verification code: %s\n\nUse this code to confirm your email address.\nExpires at %s (UTC).\n\nIf you did not register for Sobrano, ignore this email.", code, expires.UTC().Format("2006-01-02 15:04:05"))
	sendCtx, cancel := context.WithTimeout(ctx, time.Duration(math.Min(float64(cfg.SMTPTimeout), lifetime)*float64(time.Second)))
	sendErr := w.Sender.Deliver(sendCtx, email, "Sobrano: confirm your email", body)
	cancel()
	if err = w.hit("after_smtp"); err != nil {
		return err
	}
	if sendErr == nil {
		return finish("sent", "accepted")
	}
	var classified *DeliveryError
	if !errors.As(sendErr, &classified) || classified.Uncertain {
		return finish("uncertain", "smtp_uncertain")
	}
	if classified.Retryable && attempts+1 < cfg.SMTPAttempts {
		return finish("pending", "smtp_transient")
	}
	reason := "smtp_rejected"
	if classified.Retryable {
		reason = "retry_exhausted"
	}
	return finish("failed", reason)
}
func (w *Worker) Cleanup(ctx context.Context) error { return w.Store.Cleanup(ctx) }
func backoff(c Config, attempt int) int {
	if len(c.SMTPBackoff) == 0 {
		return c.Cooldown
	}
	index := attempt - 1
	if index < 0 {
		index = 0
	}
	if index >= len(c.SMTPBackoff) {
		index = len(c.SMTPBackoff) - 1
	}
	return c.SMTPBackoff[index]
}

func (w *Worker) Run(ctx context.Context, onError func()) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastClean := time.Time{}
	for ctx.Err() == nil {
		if err := w.Step(ctx); err != nil && ctx.Err() == nil && onError != nil {
			onError()
		}
		if time.Since(lastClean) > time.Duration(w.Store.config().CleanupInterval)*time.Second {
			if err := w.Cleanup(ctx); err != nil && ctx.Err() == nil && onError != nil {
				onError()
			}
			lastClean = time.Now()
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
