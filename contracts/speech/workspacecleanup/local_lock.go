package workspacecleanup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
)

// All service instances MUST share this POSIX volume. Unlike a DB session,
// flock survives a DB disconnect and is released by the kernel on process death.
// Never unlink lock files: replacing the inode would split the lock domain.
func CoordinationReady() error {
	dir := os.Getenv("WORKSPACE_COORDINATION_DIR")
	if !filepath.IsAbs(dir) {
		return errors.New("absolute shared WORKSPACE_COORDINATION_DIR required")
	}
	root, e := os.OpenRoot(dir)
	if e != nil {
		return e
	}
	return root.Close()
}
func localLock(ctx context.Context, db *pgxpool.Pool, key string, exclusive bool) (*os.File, error) {
	if e := CoordinationReady(); e != nil {
		return nil, e
	}
	var namespace string
	if e := db.QueryRow(ctx, `SELECT current_database()||':'||current_schema()`).Scan(&namespace); e != nil {
		return nil, e
	}
	digest := sha256.Sum256([]byte(namespace + ":" + key))
	root, e := os.OpenRoot(os.Getenv("WORKSPACE_COORDINATION_DIR"))
	if e != nil {
		return nil, e
	}
	defer root.Close()
	f, e := openLockFile(root, hex.EncodeToString(digest[:])+".lock")
	if e != nil {
		return nil, e
	}
	mode := syscall.LOCK_SH | syscall.LOCK_NB
	if exclusive {
		mode = syscall.LOCK_EX | syscall.LOCK_NB
	}
	if e = syscall.Flock(int(f.Fd()), mode); e != nil {
		f.Close()
		return nil, e
	}
	// Closing, rather than LOCK_UN, preserves a lock inherited by a running child.
	return f, nil
}

type ioScopeKey struct{}
type ioScope struct {
	DB        *pgxpool.Pool
	Workspace string
}

func WithWorkspaceIO(ctx context.Context, db *pgxpool.Pool, w string) context.Context {
	return context.WithValue(WithWorkspace(ctx, w), ioScopeKey{}, ioScope{db, w})
}

// A Typst child may outlive SIGKILL of its parent. Inherit the same lock inode
// so cleanup can prove both parent and child have stopped before unlinking files.
func InheritIO(ctx context.Context, cmd *exec.Cmd) (func(), error) {
	scope, ok := ctx.Value(ioScopeKey{}).(ioScope)
	if !ok || scope.Workspace == "" {
		return func() {}, nil
	}
	f, e := localLock(ctx, scope.DB, "workspace-io:"+scope.Workspace, false)
	if e != nil {
		return nil, e
	}
	cmd.ExtraFiles = append(cmd.ExtraFiles, f)
	return func() { f.Close() }, nil
}
