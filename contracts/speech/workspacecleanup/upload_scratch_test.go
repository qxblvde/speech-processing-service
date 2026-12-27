package workspacecleanup

import (
	"context"
	"io"
	"os"
	"testing"
)

func TestUploadScratchRejectsUnknownFilesWithoutDeletingKnownBytes(t *testing.T) {
	t.Setenv("AUDIO_UPLOAD_SCRATCH_DIR", t.TempDir())
	t.Setenv("TMPDIR", t.TempDir())
	ctx, release, err := BeginUploadScratch(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	file, err := CreateUploadFile(ctx, "spool")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err = file.WriteString("fixture audio"); err != nil {
		t.Fatal(err)
	}
	scope := ctx.Value(uploadScratchKey{}).(uploadScratch)
	unknown, err := scope.Root.OpenFile("unattributed", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	unknown.Close()
	if err = CleanUploadScratch(ctx, nil); err == nil {
		t.Fatal("unknown file accepted")
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(file)
	if err != nil || string(b) != "fixture audio" {
		t.Fatal("known bytes changed on refusal", err)
	}
}
func TestUploadScratchRejectsLegacyGenericTemp(t *testing.T) {
	t.Setenv("AUDIO_UPLOAD_SCRATCH_DIR", t.TempDir())
	t.Setenv("TMPDIR", t.TempDir())
	file, err := os.CreateTemp(os.TempDir(), "multipart-")
	if err != nil {
		t.Fatal(err)
	}
	name := file.Name()
	file.Close()
	if err = CleanUploadScratch(context.Background(), nil); err == nil {
		t.Fatal("legacy multipart ignored")
	}
	if _, err = os.Stat(name); err != nil {
		t.Fatal("unattributed legacy file deleted", err)
	}
}
