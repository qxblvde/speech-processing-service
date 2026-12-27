package handler

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
)

func TestStreamedFormAllowsFieldsAfterAudioWithoutGenericSpill(t *testing.T) {
	t.Setenv("AUDIO_UPLOAD_SCRATCH_DIR", t.TempDir())
	generic := t.TempDir()
	t.Setenv("TMPDIR", generic)
	ctx, release, err := workspacecleanup.BeginUploadScratch(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	reader, writer := io.Pipe()
	multi := multipart.NewWriter(writer)
	done := make(chan error, 1)
	go func() {
		part, e := multi.CreateFormFile("audio", "untrusted.wav")
		if e == nil {
			_, e = io.CopyN(part, bytes.NewReader(make([]byte, 34<<20)), 34<<20)
		}
		if e == nil {
			e = multi.WriteField("workspace_id", "workspace-after-audio")
		}
		if e == nil {
			e = multi.WriteField("language", "ru")
		}
		if e == nil {
			e = multi.Close()
		}
		_ = writer.CloseWithError(e)
		done <- e
	}()
	req := httptest.NewRequest("POST", "/", reader)
	req.Header.Set("Content-Type", multi.FormDataContentType())
	file, fields, err := readUploadForm(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() != 34<<20 {
		t.Fatal("large audio lost", err)
	}
	if fields["workspace_id"] != "workspace-after-audio" || fields["language"] != "ru" {
		t.Fatal("late fields lost", fields)
	}
	if req.MultipartForm != nil && (len(req.MultipartForm.File) != 0 || len(req.MultipartForm.Value) != 0) {
		t.Fatal("buffered multipart form was created")
	}
	entries, err := os.ReadDir(generic)
	if err != nil || len(entries) != 0 {
		t.Fatal("generic TMPDIR was used", entries, err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}
