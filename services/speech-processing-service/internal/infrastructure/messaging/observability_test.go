package messaging

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestStageLogsCarryCausalMetadataWithoutProviderOutput(t *testing.T) {
	e := setup(t)
	j := newJob()
	var output bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	defer slog.SetDefault(old)
	e.base.ASR = testASR{fn: func(context.Context) error { return errors.New("private-transcript-and-api-token") }}
	if _, err := e.delivery.Submit(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	dispatch(t, e)
	process(t, e)
	log := output.String()
	if strings.Contains(log, "private-transcript-and-api-token") {
		t.Fatal("provider detail leaked")
	}
	for _, field := range []string{`"job_id":"` + j.ID, `"audio_id":"` + j.RecordingID, `"correlation_id":"` + j.TraceID, `"stage":"asr"`, `"model_version":"` + j.EngineRevision, `"outcome":"failed"`} {
		if !strings.Contains(log, field) {
			t.Fatal("missing log field", field)
		}
	}
}
