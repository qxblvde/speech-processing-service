package audio

import (
	"context"
	"testing"
	"time"

	"audio-ingest-service/audiotest"
	"github.com/DictAI/Microservices/contracts/audio/transport/testcerts"
)

func TestProtectedPreparationTwoHours(t *testing.T) {
	f := audiotest.New(t)
	input := newStreamingWAV(7200)
	code, r := fixtureUpload(t, f, "", uploadCredential(t, nil), "", input)
	if code != 202 || input.pos != input.length {
		t.Fatalf("streamed upload: status=%d bytes=%d", code, input.pos)
	}
	s := fixtureSource(t, f, testcerts.Worker)
	n, temp := completionNormalizer(t, 7200)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	prepared, err := (Preparation{Source: s, Normalizer: n}).Prepare(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	expected := newStreamingWAV(7200)
	expected.pos = expected.length
	expected.closed = true
	verifyPrepared(t, prepared, expected, 7200)
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	assertEmptyTemp(t, temp)
	waitStorageClosed(t, f)
	gets, _, closed, active := f.Store.Counts()
	if gets != 1 || closed != 1 || active != 0 {
		t.Fatalf("stream lifecycle: get=%d close=%d active=%d", gets, closed, active)
	}
}
