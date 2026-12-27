package workspacecleanup

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"
)

// FormGate drains multipart parsing as well as durable upload writes. Until a
// multipart body is parsed, its workspace field may not yet be known.
func FormGate(ctx context.Context, db *pgxpool.Pool, exclusive bool) (func(), error) {
	installed, e := Installed(ctx, db)
	if e != nil {
		return nil, e
	}
	var localRelease = func() {}
	if installed {
		file, e := localLock(ctx, db, "workspace-upload-forms", exclusive)
		if e != nil {
			return nil, e
		}
		localRelease = func() { file.Close() }
	}
	c, err := db.Acquire(ctx)
	if err != nil {
		localRelease()
		return nil, err
	}
	lock, unlock := "pg_try_advisory_lock_shared", "pg_advisory_unlock_shared"
	if exclusive {
		lock, unlock = "pg_try_advisory_lock", "pg_advisory_unlock"
	}
	var ok bool
	if err = c.QueryRow(ctx, `SELECT `+lock+`(hashtextextended('workspace-upload-forms',0))`).Scan(&ok); err != nil || !ok {
		c.Release()
		localRelease()
		if err == nil {
			err = errors.New("upload form still active")
		}
		return nil, err
	}
	return func() {
		defer localRelease()
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, e := c.Exec(stop, `SELECT `+unlock+`(hashtextextended('workspace-upload-forms',0))`); e != nil {
			c.Conn().Close(stop)
		}
		c.Release()
	}, nil
}
