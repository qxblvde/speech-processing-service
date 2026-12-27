package workspacecleanup

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"
)

// Publication records intent BEFORE network IO, after capturing the immutable
// expected stream sequence in Publish. Confirm only after PubAck. Recovery uses
// the exclusive OS gate plus a stream barrier, never a TTL or lost callback.
func Publication(ctx context.Context, db *pgxpool.Pool, job, event string) (func() error, error) {
	installed, err := Installed(ctx, db)
	if err != nil {
		return nil, err
	}
	if !installed {
		return func() error { return nil }, nil
	}
	scope, err := JobScope(ctx, db, job)
	if err != nil {
		return nil, err
	}
	if scope == "" {
		return func() error { return nil }, nil
	}
	id := nonce()
	_, err = db.Exec(ctx, `INSERT INTO workspace_publications(publication_id,event_id,workspace_id) VALUES($1,$2,$3)`, id, event, scope)
	if err != nil {
		return nil, err
	}
	return func() error {
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, e := db.Exec(stop, `DELETE FROM workspace_publications WHERE publication_id=$1`, id)
		return e
	}, nil
}
