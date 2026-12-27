package observability

import (
	"context"
	speechtest "github.com/DictAI/Microservices/contracts/speech/testsupport"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestScrapeReadinessBoundsResourcesAndRedaction(t *testing.T) {
	db := speechtest.Database(t)
	dir := t.TempDir()
	tr := speechtest.Transcript(t)
	tr.JobID = "private-job-secret"
	tr.RecordingID = "private-audio-secret"
	tr.Segments[0].Text = "private-transcript-secret"
	speechtest.Ready(t, db, dir, tr)
	ready := false
	h := &HTTP{DB: db, Ready: func() bool { return ready }, Models: map[string]func() bool{"asr": func() bool { return ready }}, BrokerStats: func(context.Context) (uint64, int, error) { return 4, 1, nil }}
	handler := h.Handler()
	scrape := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	if w := scrape("/healthz"); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := scrape("/readyz"); w.Code != 503 {
		t.Fatal("cold start ready", w.Code)
	}
	if w := scrape("/metrics"); w.Code != 200 || !strings.Contains(w.Body.String(), `speech_model_ready{kind="asr"} 0`) {
		t.Fatal(w.Code, w.Body.String())
	}
	ready = true
	if w := scrape("/readyz"); w.Code != 200 {
		t.Fatal(w.Code)
	}
	w := scrape("/metrics")
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, secret := range []string{tr.JobID, tr.RecordingID, tr.Segments[0].Text, "job_id=", "audio_id=", "owner_user_id="} {
		if strings.Contains(w.Body.String(), secret) {
			t.Fatal("private metric data")
		}
	}
	for _, metric := range []string{"speech_total_rtf_count 1", "speech_broker_pending 4", "speech_stage_attempts_total", "speech_process_cpu_seconds_total", "speech_queue_wait_seconds_bucket"} {
		if !strings.Contains(w.Body.String(), metric) {
			t.Fatal("missing metric", metric)
		}
	}
}

func TestHistogramBucketsUseOneSnapshotDuringConcurrentCompletion(t *testing.T) {
	db := speechtest.Database(t)
	tr := speechtest.Transcript(t)
	speechtest.Ready(t, db, t.TempDir(), tr)
	ctx := context.Background()
	written := false
	h := &HTTP{DB: db, afterStageCount: func(stage string) {
		if stage != "prepare_audio" || written {
			return
		}
		written = true
		_, err := db.Exec(ctx, `INSERT INTO speech_job_stages(job_id,stage,input_sha256,attempt_count,state,artifact)VALUES($1,'prepare_audio',repeat('0',64),1,'completed','{}');`, tr.JobID)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(ctx, `INSERT INTO speech_stage_attempts(job_id,stage,attempt_number,lease_generation,state,reason,started_at,finished_at)VALUES($1,'prepare_audio',1,1,'completed','completed',clock_timestamp()-interval '1 second',clock_timestamp())`, tr.JobID)
		if err != nil {
			t.Fatal(err)
		}
	}}
	scrape := func() string {
		w := httptest.NewRecorder()
		h.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	first := scrape()
	for _, line := range []string{`speech_stage_duration_seconds_bucket{stage="prepare_audio",le="5"} 0`, `speech_stage_duration_seconds_bucket{stage="prepare_audio",le="+Inf"} 0`, `speech_stage_duration_seconds_count{stage="prepare_audio"} 0`} {
		if !strings.Contains(first, line) {
			t.Fatal("inconsistent snapshot", line, first)
		}
	}
	h.afterStageCount = nil
	if !strings.Contains(scrape(), `speech_stage_duration_seconds_count{stage="prepare_audio"} 1`) {
		t.Fatal("next snapshot missed completed attempt")
	}
}
