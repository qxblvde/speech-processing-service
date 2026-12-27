package persistence_test

import (
	"context"
	"os"
	"strings"
	"testing"

	p "github.com/DictAI/Microservices/services/speech-processing-service/internal/infrastructure/persistence"
)

func TestArtifactsImmutableDurableAndBounded(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	s, err := p.NewFileArtifacts(root)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := s.PutJSON(ctx, "key", map[string]string{"text": "unchanged"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.PutJSON(ctx, "key", map[string]string{"text": "changed"}); err == nil {
		t.Fatal("overwrote immutable artifact")
	}
	s.Close()
	s, err = p.NewFileArtifacts(root)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var data map[string]string
	if err = s.GetJSON(ctx, ref, &data); err != nil || data["text"] != "unchanged" {
		t.Fatal("reopen lost artifact", err)
	}
	audio, err := s.PutAudio(ctx, "source", strings.NewReader("wav fixture"))
	if err != nil {
		t.Fatal(err)
	}
	path, err := s.AudioPath(ctx, audio)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("corrupted!!"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.AudioPath(ctx, audio); err == nil {
		t.Fatal("corrupt checkpoint accepted")
	}
	bad := ref
	bad.URI = "artifact://speech/../../outside.json"
	if err = s.GetJSON(ctx, bad, &data); err == nil {
		t.Fatal("path traversal")
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = s.PutJSON(ctx, "cancel", data); err == nil {
		t.Fatal("ignored cancellation")
	}
}
