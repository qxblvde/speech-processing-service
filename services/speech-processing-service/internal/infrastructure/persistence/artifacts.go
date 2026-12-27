package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/jackc/pgx/v5/pgxpool"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"github.com/google/uuid"
)

// FileArtifacts is a crash-safe adapter for an explicitly provisioned durable
// POSIX volume shared by workers. It never uses the OS temporary directory as
// artifact storage. Deployment/retention policy belongs to .17/.24.
type FileArtifacts struct {
	root      *os.Root
	directory string
	DB        *pgxpool.Pool
	// Fault injection for cross-service cleanup crash tests; never configured by runtime.
	CleanupFault func() error
}

func NewFileArtifacts(directory string) (*FileArtifacts, error) {
	if !filepath.IsAbs(directory) {
		return nil, errors.New("absolute durable artifact directory required")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	r, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	return &FileArtifacts{root: r, directory: directory}, nil
}
func (f *FileArtifacts) Close() error { return f.root.Close() }
func objectName(key, suffix string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:]) + suffix
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(b)
}

type cappedWriter struct {
	w         io.Writer
	remaining int64
}

func (w *cappedWriter) Write(b []byte) (int, error) {
	if int64(len(b)) > w.remaining {
		return 0, errors.New("artifact byte limit")
	}
	n, e := w.w.Write(b)
	w.remaining -= int64(n)
	return n, e
}

// install fsyncs data, links without replacing an existing object, then fsyncs
// the directory. A crash leaves either no key or the complete immutable object.
func (f *FileArtifacts) install(ctx context.Context, key, suffix string, limit int64, write func(io.Writer) error) (app.ArtifactRef, error) {
	var empty app.ArtifactRef
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	name := objectName(key, suffix)
	if err := f.register(ctx, name); err != nil {
		return empty, err
	}
	pending := ".pending-" + name + "-" + uuid.NewString()
	out, err := f.root.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return empty, err
	}
	defer f.root.Remove(pending)
	h := sha256.New()
	counter := &cappedWriter{w: io.MultiWriter(out, h), remaining: limit}
	err = write(counter)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = out.Sync()
	}
	closeErr := out.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return empty, err
	}
	expected := hex.EncodeToString(h.Sum(nil))
	size := limit - counter.remaining
	if err = f.root.Link(pending, name); err != nil && !errors.Is(err, os.ErrExist) {
		return empty, err
	}
	ref := app.ArtifactRef{URI: "artifact://speech/" + name, SHA256: expected, SizeByte: size}
	if err != nil {
		// Concurrent/replayed writes may reuse only identical bytes.
		if verifyErr := f.verify(ctx, ref, limit); verifyErr != nil {
			return empty, &app.StageError{Stage: app.StageStorage, Retryable: false, Cause: ErrConflict}
		}
	}
	dir, err := f.root.Open(".")
	if err != nil {
		return empty, err
	}
	err = dir.Sync()
	dir.Close()
	if err != nil {
		return empty, err
	}
	return ref, nil
}
func (f *FileArtifacts) Put(ctx context.Context, a app.Artifact) (app.ArtifactRef, error) {
	if err := app.ValidateArtifact(a); err != nil {
		return app.ArtifactRef{}, err
	}
	return f.PutJSON(ctx, "canonical:"+a.JobID, a.Transcript)
}
func (f *FileArtifacts) PutJSON(ctx context.Context, key string, value any) (app.ArtifactRef, error) {
	return f.install(ctx, key, ".json", app.MaxArtifactBytes, func(w io.Writer) error { return json.NewEncoder(w).Encode(value) })
}
func (f *FileArtifacts) PutAudio(ctx context.Context, key string, source io.Reader) (app.ArtifactRef, error) {
	return f.install(ctx, key, ".audio", 1<<30, func(w io.Writer) error {
		_, err := io.CopyBuffer(w, contextReader{ctx, io.LimitReader(source, (1<<30)+1)}, make([]byte, 32*1024))
		return err
	})
}

var safeObject = regexp.MustCompile(`^[a-f0-9]{64}\.(json|audio)$`)

func (f *FileArtifacts) name(ref app.ArtifactRef) (string, error) {
	name := strings.TrimPrefix(ref.URI, "artifact://speech/")
	if !strings.HasPrefix(ref.URI, "artifact://speech/") || !safeObject.MatchString(name) || ref.SizeByte <= 0 {
		return "", ErrConflict
	}
	return name, nil
}
func (f *FileArtifacts) verify(ctx context.Context, ref app.ArtifactRef, limit int64) error {
	name, err := f.name(ref)
	if err != nil || ref.SizeByte > limit {
		return ErrConflict
	}
	in, err := f.root.Open(name)
	if err != nil {
		return err
	}
	defer in.Close()
	stat, err := in.Stat()
	if err != nil {
		return err
	}
	if !stat.Mode().IsRegular() || stat.Size() != ref.SizeByte {
		return ErrConflict
	}
	h := sha256.New()
	n, err := io.CopyBuffer(h, contextReader{ctx, io.LimitReader(in, limit+1)}, make([]byte, 32*1024))
	if err != nil {
		return err
	}
	if n != ref.SizeByte || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return ErrConflict
	}
	return nil
}
func (f *FileArtifacts) GetJSON(ctx context.Context, ref app.ArtifactRef, value any) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	if err := f.verify(ctx, ref, app.MaxArtifactBytes); err != nil {
		return err
	}
	name, err := f.name(ref)
	if err != nil {
		return err
	}
	if !strings.HasSuffix(name, ".json") {
		return ErrConflict
	}
	in, err := f.root.Open(name)
	if err != nil {
		return err
	}
	defer in.Close()
	d := json.NewDecoder(contextReader{ctx, io.LimitReader(in, app.MaxArtifactBytes+1)})
	d.DisallowUnknownFields()
	if err = d.Decode(value); err != nil {
		return err
	}
	var extra any
	if err = d.Decode(&extra); err != io.EOF {
		return ErrConflict
	}
	return nil
}
func (f *FileArtifacts) AudioPath(ctx context.Context, ref app.ArtifactRef) (string, error) {
	name, err := f.name(ref)
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(name, ".audio") {
		return "", ErrConflict
	}
	if err = f.verify(ctx, ref, 1<<30); err != nil {
		return "", err
	}
	return filepath.Join(f.directory, name), nil
}

// FindJSON recovers a fully installed object after a crash before checkpoint
// commit. The deterministic key includes job/version and all input hashes.
func (f *FileArtifacts) FindJSON(ctx context.Context, key string, value any) (app.ArtifactRef, bool, error) {
	name := objectName(key, ".json")
	in, err := f.root.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return app.ArtifactRef{}, false, nil
	}
	if err != nil {
		return app.ArtifactRef{}, false, err
	}
	stat, err := in.Stat()
	if err != nil {
		in.Close()
		return app.ArtifactRef{}, false, err
	}
	if !stat.Mode().IsRegular() || stat.Size() <= 0 || stat.Size() > app.MaxArtifactBytes {
		in.Close()
		return app.ArtifactRef{}, false, ErrConflict
	}
	h := sha256.New()
	_, err = io.CopyBuffer(h, contextReader{ctx, io.LimitReader(in, app.MaxArtifactBytes+1)}, make([]byte, 32*1024))
	in.Close()
	if err != nil {
		return app.ArtifactRef{}, false, err
	}
	ref := app.ArtifactRef{URI: "artifact://speech/" + name, SHA256: hex.EncodeToString(h.Sum(nil)), SizeByte: stat.Size()}
	if err = f.GetJSON(ctx, ref, value); err != nil {
		return app.ArtifactRef{}, false, err
	}
	return ref, true, nil
}
