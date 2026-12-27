package speech_test

import (
	"context"
	speech "github.com/DictAI/Microservices/contracts/speech"
	"os"
	"path/filepath"
	"testing"
)

func TestArtifactChecksumSchemaAndRootConfinement(t *testing.T) {
	dir := t.TempDir()
	b, err := os.ReadFile("examples/anonymous.json")
	if err != nil {
		t.Fatal(err)
	}
	name := speech.Digest([]byte("key")) + ".json"
	path := filepath.Join(dir, name)
	ref := speech.ArtifactRef{Kind: "canonical_transcript", SchemaVersion: speech.SchemaVersion, StorageRef: "artifact://speech/" + name, SHA256: speech.Digest(b), SizeBytes: int64(len(b))}
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = speech.ReadArtifact(context.Background(), dir, ref); err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte{}, b...)
	corrupt[0] = '['
	if err = os.WriteFile(path, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = speech.ReadArtifact(context.Background(), dir, ref); err == nil {
		t.Fatal("corrupt artifact accepted")
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside.json")
	if err = os.WriteFile(outside, b, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(outside, path); err != nil {
		t.Fatal(err)
	}
	if _, _, err = speech.ReadArtifact(context.Background(), dir, ref); err == nil {
		t.Fatal("symlink escaped root")
	}
}
