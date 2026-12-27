package workspacecleanup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

var uploadScopeName = regexp.MustCompile(`^scope-[a-f0-9]{64}$`)
var uploadRequestName = regexp.MustCompile(`^request-[a-f0-9]{32}$`)
var uploadFileName = regexp.MustCompile(`^(audio|spool)-[a-f0-9]{32}\.wav$`)

type uploadScratchKey struct{}
type uploadScratch struct {
	DB   *pgxpool.Pool
	Root *os.Root
}

// This directory is exclusively for disposable upload copies, never durable
// sources. Each DB/schema has its own scope. No generic TMPDIR is swept.
func UploadScratchReady() error {
	dir := filepath.Clean(os.Getenv("AUDIO_UPLOAD_SCRATCH_DIR"))
	home, _ := os.UserHomeDir()
	if !filepath.IsAbs(dir) || dir == "/" || dir == "/tmp" || dir == "/var/tmp" || dir == filepath.Clean(os.TempDir()) || dir == home || dir == os.Getenv("WORKSPACE_COORDINATION_DIR") {
		return errors.New("dedicated absolute AUDIO_UPLOAD_SCRATCH_DIR required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !uploadScopeName.MatchString(entry.Name()) || !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			return errors.New("unknown entry in upload scratch root")
		}
	}
	return nil
}
func uploadScope(ctx context.Context, db *pgxpool.Pool) (*os.Root, error) {
	if err := UploadScratchReady(); err != nil {
		return nil, err
	}
	namespace := "in-process-fixture"
	if db != nil {
		if err := db.QueryRow(ctx, `SELECT current_database()||':'||current_schema()`).Scan(&namespace); err != nil {
			return nil, err
		}
	}
	digest := sha256.Sum256([]byte(namespace))
	name := "scope-" + hex.EncodeToString(digest[:])
	root, err := os.OpenRoot(filepath.Clean(os.Getenv("AUDIO_UPLOAD_SCRATCH_DIR")))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if err = root.Mkdir(name, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := root.Lstat(name)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("unsafe upload scratch scope")
	}
	return root.OpenRoot(name)
}

// BeginUploadScratch owns the form gate from before the first byte is staged
// through completion of every spool. Nested Submit reuses the handler's scope.
// A direct Submit also takes the global gate, including anonymous uploads.
func BeginUploadScratch(ctx context.Context, db *pgxpool.Pool) (context.Context, func(), error) {
	if existing, ok := ctx.Value(uploadScratchKey{}).(uploadScratch); ok && existing.DB == db {
		return ctx, func() {}, nil
	}
	release := func() {}
	if db != nil {
		var err error
		release, err = FormGate(ctx, db, false)
		if err != nil {
			return ctx, nil, err
		}
	}
	parent, err := uploadScope(ctx, db)
	if err != nil {
		release()
		return ctx, nil, err
	}
	name := "request-" + nonce()
	if err = parent.Mkdir(name, 0700); err != nil {
		parent.Close()
		release()
		return ctx, nil, err
	}
	root, err := parent.OpenRoot(name)
	if err != nil {
		parent.RemoveAll(name)
		parent.Close()
		release()
		return ctx, nil, err
	}
	cleanup := func() { root.Close(); _ = parent.RemoveAll(name); parent.Close(); release() }
	return context.WithValue(ctx, uploadScratchKey{}, uploadScratch{db, root}), cleanup, nil
}
func CreateUploadFile(ctx context.Context, role string) (*os.File, error) {
	scope, ok := ctx.Value(uploadScratchKey{}).(uploadScratch)
	if !ok || (role != "audio" && role != "spool") {
		return nil, errors.New("upload scratch context required")
	}
	return scope.Root.OpenFile(role+"-"+nonce()+".wav", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
}

// CleanUploadScratch MUST run under the exclusive FormGate. All requests in
// this namespace are then finished or dead; their staging copies are disposable
// even when the workspace field was never parsed. Other live uploads retain the
// shared gate and prevent this sweep. Unknown entries fail closed.
func CleanUploadScratch(ctx context.Context, db *pgxpool.Pool) error {
	legacy, err := os.ReadDir(os.TempDir())
	if err != nil {
		return err
	}
	for _, entry := range legacy {
		if strings.HasPrefix(entry.Name(), "multipart-") || strings.HasPrefix(entry.Name(), "dictai-upload-") {
			return errors.New("unattributed legacy upload tempfile blocks deletion")
		}
	}
	root, err := uploadScope(ctx, db)
	if err != nil {
		return err
	}
	defer root.Close()
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !uploadRequestName.MatchString(entry.Name()) || !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			return errors.New("unattributed upload scratch entry")
		}
		request, err := root.OpenRoot(entry.Name())
		if err != nil {
			return err
		}
		files, err := request.Open(".")
		if err != nil {
			request.Close()
			return err
		}
		children, err := files.ReadDir(-1)
		files.Close()
		request.Close()
		if err != nil {
			return err
		}
		for _, child := range children {
			if !uploadFileName.MatchString(child.Name()) || !child.Type().IsRegular() {
				return errors.New("unattributed file in upload scratch request")
			}
		}
	}
	for _, entry := range entries {
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = root.RemoveAll(entry.Name()); err != nil {
			return err
		}
	}
	d, err = root.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
