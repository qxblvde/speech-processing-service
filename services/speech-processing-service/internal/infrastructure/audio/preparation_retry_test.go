package audio

import (
	"context"
	"errors"
	"io"
	"strings"
	"syscall"
	"testing"

	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type sourceFunc func(context.Context, app.AudioRequest) (io.ReadCloser, error)

func (f sourceFunc) Open(c context.Context, r app.AudioRequest) (io.ReadCloser, error) {
	return f(c, r)
}
func TestPreparationClassifiesActualPortErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		retry bool
	}{
		{"unavailable", status.Error(codes.Unavailable, "source down"), true},
		{"denied", status.Error(codes.PermissionDenied, "denied"), false},
		{"missing", status.Error(codes.NotFound, "missing"), false},
		{"cancelled", context.Canceled, false},
		{"io", syscall.EIO, true},
		{"malformed", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, _ := completionNormalizer(t, 1)
			p := Preparation{Normalizer: n, Source: sourceFunc(func(context.Context, app.AudioRequest) (io.ReadCloser, error) {
				if tc.err != nil {
					return nil, tc.err
				}
				return io.NopCloser(strings.NewReader("broken WAV")), nil
			})}
			_, err := p.PrepareAudio(context.Background(), app.AudioRequest{RecordingID: "r", OwnerUserID: "o"})
			var se *app.StageError
			if !errors.As(err, &se) || se.Retryable != tc.retry {
				t.Fatalf("classification: %v (%+v)", err, se)
			}
		})
	}
}
