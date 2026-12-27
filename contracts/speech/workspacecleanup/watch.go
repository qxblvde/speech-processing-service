package workspacecleanup

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"
)

// Watch interrupts external inference on deletion or loss of the authority DB.
func Watch(parent context.Context, db *pgxpool.Pool, w string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	if w == "" {
		return ctx, cancel
	}
	installed, err := Installed(ctx, db)
	if err != nil {
		cancel()
		return ctx, cancel
	}
	if !installed {
		return ctx, cancel
	}
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				check, stop := context.WithTimeout(ctx, time.Second)
				var deleted bool
				err := db.QueryRow(check, `SELECT EXISTS(SELECT 1 FROM workspace_deletions WHERE workspace_id=$1)`, w).Scan(&deleted)
				stop()
				if err != nil || deleted {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, cancel
}
