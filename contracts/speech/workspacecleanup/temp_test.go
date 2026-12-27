package workspacecleanup

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestScopedScratchIsolationAndHistoricalFailClosed(t *testing.T) {
	root := t.TempDir()
	w := "22222222-2222-4222-8222-222222222222"
	keep := "33333333-3333-4333-8333-333333333333"
	dir, e := TempDir(WithWorkspace(context.Background(), w), root, "ignored")
	if e != nil {
		t.Fatal(e)
	}
	other, e := TempDir(WithWorkspace(context.Background(), keep), root, "ignored")
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, "audio"), []byte("fixture"), 0600); e != nil {
		t.Fatal(e)
	}
	legacy, e := os.MkdirTemp(root, "dictai-audio-")
	if e != nil {
		t.Fatal(e)
	}
	if e = CleanupTemp(root, w, "dictai-audio-"); e == nil {
		t.Fatal("unattributed scratch ignored")
	}
	if e = os.Remove(legacy); e != nil {
		t.Fatal(e)
	}
	if e = CleanupTemp(root, w, "dictai-audio-"); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Stat(dir); !os.IsNotExist(e) {
		t.Fatal("target scratch remains")
	}
	if _, e = os.Stat(other); e != nil {
		t.Fatal("other workspace changed")
	}
	if e = CleanupTemp(root, w, "dictai-audio-"); e != nil {
		t.Fatal("retry", e)
	}
}
