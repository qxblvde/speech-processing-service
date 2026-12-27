package application

import (
	"context"
	"testing"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

type fakeEngine struct{}

func (e *fakeEngine) Process(context.Context, AudioInput) (domain.Transcript, error) {
	return domain.Transcript{RecordingID: "selected-fake"}, nil
}

func TestNewCompositionSelectsRegisteredEngine(t *testing.T) {
	fake := &fakeEngine{}
	composition, err := NewComposition(RuntimeConfig{Engine: "fake"}, map[string]Engine{"fake": fake})
	if err != nil {
		t.Fatal(err)
	}
	transcript, err := composition.Engine.Process(context.Background(), AudioInput{})
	if err != nil {
		t.Fatal(err)
	}
	if transcript.RecordingID != "selected-fake" {
		t.Fatalf("unexpected engine selected: %+v", transcript)
	}
}

func TestNewCompositionRejectsUnknownEngine(t *testing.T) {
	if _, err := NewComposition(RuntimeConfig{Engine: "missing"}, map[string]Engine{}); err == nil {
		t.Fatal("expected unknown engine error")
	}
}

func TestNewCompositionRequiresEngine(t *testing.T) {
	if _, err := NewComposition(RuntimeConfig{}, nil); err != ErrEngineNotConfigured {
		t.Fatalf("want ErrEngineNotConfigured, got %v", err)
	}
}
