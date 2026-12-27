// Package workspacecleanup implements the durable, database-authenticated
// cleanup protocol. Database credentials are service credentials; no user JWT
// or unsigned broker message can authorize a cleanup operation.
package workspacecleanup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"github.com/jackc/pgx/v5"
	"log/slog"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrDeleted = errors.New("workspace deleted")
var errBusy = errors.New("workspace IO still active")

func nonce() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

func Installed(ctx context.Context, db *pgxpool.Pool) (bool, error) {
	var yes bool
	err := db.QueryRow(ctx, `SELECT to_regclass('workspace_deletions') IS NOT NULL`).Scan(&yes)
	return yes, err
}

// Gate holds a session lock through external IO, not just its SQL update.
// Cleanup takes the exclusive form, then rechecks the durable intent.
func Gate(ctx context.Context, db *pgxpool.Pool, workspace string) (func(), error) {
	if workspace == "" {
		return func() {}, nil
	}
	installed, err := Installed(ctx, db)
	if err != nil {
		return nil, err
	}
	if !installed {
		return func() {}, nil
	}
	local, err := localLock(ctx, db, "workspace-io:"+workspace, false)
	if err != nil {
		return nil, err
	}
	c, err := db.Acquire(ctx)
	if err != nil {
		local.Close()
		return nil, err
	}
	key := "workspace-io:" + workspace
	activity := nonce()
	var locked bool
	if err = c.QueryRow(ctx, `SELECT pg_try_advisory_lock_shared(hashtextextended($1,0))`, key).Scan(&locked); err != nil || !locked {
		c.Release()
		local.Close()
		if err == nil {
			err = ErrDeleted
		}
		return nil, err
	}
	release := func() {
		defer local.Close()
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = c.Exec(stop, `DELETE FROM workspace_activities WHERE activity_id=$1`, activity)
		if _, e := c.Exec(stop, `SELECT pg_advisory_unlock_shared(hashtextextended($1,0))`, key); e != nil {
			c.Conn().Close(stop)
		}
		c.Release()
	}
	var deleted bool
	err = c.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM workspace_deletions WHERE workspace_id=$1)`, workspace).Scan(&deleted)
	if err != nil || deleted {
		release()
		if err == nil {
			err = ErrDeleted
		}
		return nil, err
	}
	if _, err = c.Exec(ctx, `INSERT INTO workspace_activities(activity_id,workspace_id)VALUES($1,$2)`, activity, workspace); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func JobGate(ctx context.Context, db *pgxpool.Pool, job string) (func(), error) {
	scope, err := JobScope(ctx, db, job)
	if err != nil {
		return nil, err
	}
	return Gate(ctx, db, scope)
}

// Run retries cleanup after failure/restart. A failed action never sets its flag.
// Only the service owning the resource runs that action. Finalization is safe
// even if two service replicas observe the same intent.
func Run(ctx context.Context, db *pgxpool.Pool, resource string, action func(context.Context, string) error) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := Step(ctx, db, resource, action)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil {
				logCleanupFailure(slog.Default(), resource, err)
			}
		}
	}
}
func Step(ctx context.Context, db *pgxpool.Pool, resource string, action func(context.Context, string) error) error {
	if resource != "audio" && resource != "files" && resource != "broker" && resource != "summary" {
		return errors.New("invalid cleanup resource")
	}
	installed, err := Installed(ctx, db)
	if err != nil || !installed {
		return err
	}
	rows, err := db.Query(ctx, `SELECT d.workspace_id FROM workspace_deletions d LEFT JOIN workspace_cleanup_retries r ON r.workspace_id=d.workspace_id AND r.resource=$1 WHERE d.completed_at IS NULL AND NOT d.`+resource+`_done AND (r.next_attempt_at IS NULL OR r.next_attempt_at<=clock_timestamp()) ORDER BY COALESCE(r.next_attempt_at,d.created_at),d.created_at LIMIT 32`, resource)
	if err != nil {
		return err
	}
	var candidates []string
	for rows.Next() {
		var w string
		if err = rows.Scan(&w); err != nil {
			rows.Close()
			return err
		}
		candidates = append(candidates, w)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	var failures []error
	for _, w := range candidates {
		if ctx.Err() != nil {
			return errors.Join(append(failures, ctx.Err())...)
		}
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = stepWorkspace(attempt, db, w, resource, action)
		cancel()
		if err != nil {
			if !errors.Is(err, errBusy) {
				failures = append(failures, err)
			}
			_, scheduleErr := db.Exec(ctx, `INSERT INTO workspace_cleanup_retries(workspace_id,resource,attempts,next_attempt_at)VALUES($1,$2,1,clock_timestamp()+interval '1 second') ON CONFLICT(workspace_id,resource) DO UPDATE SET attempts=workspace_cleanup_retries.attempts+1,next_attempt_at=clock_timestamp()+LEAST(60,workspace_cleanup_retries.attempts*workspace_cleanup_retries.attempts+1)*interval '1 second'`, w, resource)
			if scheduleErr != nil {
				failures = append(failures, scheduleErr)
			}
		}
	}
	return errors.Join(failures...)
}

func stepWorkspace(ctx context.Context, db *pgxpool.Pool, w, resource string, action func(context.Context, string) error) error {
	local, err := localLock(ctx, db, "workspace-io:"+w, true)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return errBusy
	}
	if err != nil {
		return err
	}
	defer local.Close()
	c, err := db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer c.Release()
	key := "workspace-io:" + w
	var locked bool
	if err = c.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, key).Scan(&locked); err != nil || !locked {
		if err == nil {
			err = errBusy
		}
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, e := c.Exec(stop, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, key); e != nil {
			c.Conn().Close(stop)
		}
	}()
	var needed bool
	if err = c.QueryRow(ctx, `SELECT completed_at IS NULL AND NOT `+resource+`_done FROM workspace_deletions WHERE workspace_id=$1`, w).Scan(&needed); err != nil || !needed {
		return err
	}
	// The kernel exclusive lock proves all original processes AND inherited
	// children have drained. Stale DB callbacks can now be reconciled safely.
	if _, err = c.Exec(ctx, `DELETE FROM workspace_activities WHERE workspace_id=$1`, w); err != nil {
		return err
	}
	if resource == "summary" && strings.HasPrefix(w, "account:") {
		user := strings.TrimPrefix(w, "account:")
		var email string
		err = c.QueryRow(ctx, `SELECT email FROM account_deletion_emails WHERE user_id=$1`, user).Scan(&email)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil {
			releaseEmail, e := RecipientGate(ctx, db, email, true)
			if e != nil {
				return e
			}
			defer releaseEmail()
			if _, e = c.Exec(ctx, `SELECT cleanup_account_memberships($1)`, user); e != nil {
				return e
			}
		}
	}
	if err = action(ctx, w); err != nil {
		return err
	}
	if _, err = c.Exec(ctx, `UPDATE workspace_deletions SET `+resource+`_done=true WHERE workspace_id=$1`, w); err != nil {
		return err
	}
	if _, err = c.Exec(ctx, `DELETE FROM workspace_cleanup_retries WHERE workspace_id=$1 AND resource=$2`, w, resource); err != nil {
		return err
	}
	var done bool
	return c.QueryRow(ctx, `SELECT finish_workspace_deletion($1)`, w).Scan(&done)
}
