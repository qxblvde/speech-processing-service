package handler_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"audio-ingest-service/internal/application"
	"audio-ingest-service/internal/presentation/handler"
	"audio-ingest-service/internal/presentation/middleware"
	"github.com/gin-gonic/gin"
)

type originalRepo struct{ reader io.ReadCloser }

func (r originalRepo) Submit(context.Context, application.V2UploadInput) (application.V2UploadResult, error) {
	panic("unused")
}
func (r originalRepo) Session(context.Context, string, string) (map[string]any, error) {
	panic("unused")
}
func (r originalRepo) Original(context.Context, string, string) (io.ReadCloser, error) {
	return r.reader, nil
}

type readFailure struct{ err error }

func (r readFailure) Read([]byte) (int, error) { return 0, r.err }

type bytesAndFailure struct{}

func (bytesAndFailure) Read(p []byte) (int, error) {
	return copy(p, bytes.Repeat([]byte("x"), 32768)), errors.New("storage disconnected")
}

type trackedReader struct {
	io.Reader
	closed bool
}

func (r *trackedReader) Close() error { r.closed = true; return nil }

func originalRouter(r io.ReadCloser) *gin.Engine {
	h := &handler.V2UploadHandler{Service: &application.V2UploadService{Repository: originalRepo{r}}}
	router := gin.New()
	router.Use(middleware.Recovery(slog.New(slog.NewTextHandler(io.Discard, nil))))
	router.GET("/original", h.Original)
	return router
}

func TestOriginalInitialReadErrorsBeforeHeaders(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader io.Reader
		status int
	}{
		{"missing", readFailure{fs.ErrNotExist}, 404},
		{"offline", readFailure{errors.New("offline")}, 503},
		{"empty", bytes.NewReader(nil), 503},
		{"partial_failure", bytesAndFailure{}, 503},
		{"complete_small", bytes.NewBufferString("RIFF bytes"), 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &trackedReader{Reader: tc.reader}
			out := httptest.NewRecorder()
			originalRouter(r).ServeHTTP(out, httptest.NewRequest("GET", "/original", nil))
			if out.Code != tc.status || !r.closed {
				t.Fatalf("status=%d closed=%v", out.Code, r.closed)
			}
			if tc.status != 200 && out.Header().Get("Content-Disposition") != "" {
				t.Fatal("download headers on error")
			}
		})
	}
}

func TestOriginalLateReadErrorAbortsHTTPTransfer(t *testing.T) {
	// Exceed net/http's buffering so a client receives headers and some bytes
	// before the backend fails. The response body must not end cleanly.
	r := &trackedReader{Reader: io.MultiReader(bytes.NewReader(bytes.Repeat([]byte("x"), 65536)), readFailure{errors.New("storage disconnected")})}
	server := httptest.NewServer(originalRouter(r))
	defer server.Close()
	response, err := http.Get(server.URL + "/original")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	_, err = io.ReadAll(response.Body)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected incomplete transfer, got %v", err)
	}
}
