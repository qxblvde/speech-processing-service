package speech

import (
	"context"
	"io"
	"os"
	"regexp"
	"strings"
)

var objectPattern = regexp.MustCompile(`^[a-f0-9]{64}\.json$`)

// ReadArtifact resolves only the provisioned local artifact namespace, confined
// by os.Root (including symlinks). It never fetches arbitrary URLs from events.
func ReadArtifact(ctx context.Context, directory string, ref ArtifactRef) ([]byte, Transcript, error) {
	var t Transcript
	if err := ref.Validate(); err != nil {
		return nil, t, err
	}
	name := strings.TrimPrefix(ref.StorageRef, "artifact://speech/")
	if !strings.HasPrefix(ref.StorageRef, "artifact://speech/") || !objectPattern.MatchString(name) {
		return nil, t, ErrInvalid
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, t, err
	}
	defer root.Close()
	f, err := root.Open(name)
	if err != nil {
		return nil, t, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, t, err
	}
	if !st.Mode().IsRegular() || st.Size() != ref.SizeBytes {
		return nil, t, ErrInvalid
	}
	b, err := io.ReadAll(io.LimitReader(&contextReader{ctx, f}, ref.SizeBytes+1))
	if err != nil {
		return nil, t, err
	}
	if int64(len(b)) != ref.SizeBytes || Digest(b) != ref.SHA256 {
		return nil, t, ErrInvalid
	}
	t, err = DecodeTranscript(b)
	return b, t, err
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
