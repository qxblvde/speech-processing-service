package workspacecleanup

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestAccountScratchIsolation(t *testing.T) {
	parent := t.TempDir()
	user := "account:11111111-1111-4111-8111-111111111111"
	other := "account:22222222-2222-4222-8222-222222222222"
	a, err := TempDir(WithWorkspace(context.Background(), user), parent, "typst-")
	if err != nil {
		t.Fatal(err)
	}
	b, err := TempDir(WithWorkspace(context.Background(), other), parent, "typst-")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(a, "source"), []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = CleanupTemp(parent, user, "typst-"); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(a); !os.IsNotExist(err) {
		t.Fatalf("deleted account scratch remains: %v", err)
	}
	if _, err = os.Stat(b); err != nil {
		t.Fatalf("other account scratch changed: %v", err)
	}
	if _, err = TempDir(WithWorkspace(context.Background(), "account:../escape"), parent, "typst-"); err == nil {
		t.Fatal("unsafe account scope accepted")
	}
}
