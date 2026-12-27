package transcript

import (
	"context"
	"errors"
	"testing"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/domain"
)

// Deterministically cancel after entering the matching loop, rather than race
// a timer against fast hardware or accidentally test only the entry check.
type matchingContext struct {
	context.Context
	cancel context.CancelFunc
	checks int
}

func (c *matchingContext) Err() error {
	c.checks++
	if c.checks == 4 {
		c.cancel()
	}
	return c.Context.Err()
}
func TestFusionCancellationDuringSpeakerMatching(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &matchingContext{Context: base, cancel: cancel}
	turns := make([]SpeakerTurn, 100000)
	for i := range turns {
		turns[i] = SpeakerTurn{Interval: domain.Interval{StartUS: 0, EndUS: 1000}, RawSpeakerID: "a"}
	}
	_, err := bestSpeakerContext(ctx, domain.Interval{StartUS: 0, EndUS: 1000}, turns)
	if !errors.Is(err, context.Canceled) || ctx.checks != 4 {
		t.Fatalf("matching did not stop: %v checks=%d", err, ctx.checks)
	}
}
