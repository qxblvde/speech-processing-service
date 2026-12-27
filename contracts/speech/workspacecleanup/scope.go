package workspacecleanup

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"strings"
)

// AccountScopesInstalled keeps pre-migration tests and rolling schema inspection explicit.
func AccountScopesInstalled(ctx context.Context, db *pgxpool.Pool) (bool, error) {
	var yes bool
	err := db.QueryRow(ctx, `SELECT to_regprocedure('cleanup_scope(text,text)') IS NOT NULL`).Scan(&yes)
	return yes, err
}
func Scope(ctx context.Context, db *pgxpool.Pool, workspace, owner string) (string, error) {
	installed, err := AccountScopesInstalled(ctx, db)
	if err != nil {
		return "", err
	}
	if !installed {
		return workspace, nil
	}
	var scope string
	err = db.QueryRow(ctx, `SELECT cleanup_scope($1,$2)`, workspace, owner).Scan(&scope)
	return scope, err
}
func JobScope(ctx context.Context, db *pgxpool.Pool, job string) (string, error) {
	installed, err := AccountScopesInstalled(ctx, db)
	if err != nil {
		return "", err
	}
	var scope string
	if installed {
		err = db.QueryRow(ctx, `SELECT job_cleanup_scope($1)`, job).Scan(&scope)
	} else {
		err = db.QueryRow(ctx, `SELECT COALESCE(request->'access'->>'workspace_id','') FROM speech_jobs WHERE job_id=$1`, job).Scan(&scope)
	}
	return scope, err
}

// RecipientGate fences SMTP calls against account membership cleanup. All
// callers use the same normalized email; lock files contain only its digest.
func RecipientGate(ctx context.Context, db *pgxpool.Pool, email string, exclusive bool) (func(), error) {
	f, err := localLock(ctx, db, "account-email:"+strings.ToLower(strings.TrimSpace(email)), exclusive)
	if err != nil {
		return nil, err
	}
	return func() { f.Close() }, nil
}
