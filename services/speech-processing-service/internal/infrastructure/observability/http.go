// Package observability exposes bounded labels and sanitized operational data.
package observability

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type HTTP struct {
	DB              *pgxpool.Pool
	Ready           func() bool
	Models          map[string]func() bool
	PeakRSS         map[string]func() int64
	afterStageCount func(string) // deterministic concurrent-writer seam for snapshot regression
	BrokerStats     func(context.Context) (uint64, int, error)
}

var stages = []string{"prepare_audio", "asr", "diarization", "timeline_fusion", "persist_canonical"}
var bounds = []float64{.1, 1, 5, 30, 60, 300, 900, 3600, 21600}

func (h *HTTP) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if h.Ready == nil || !h.Ready() || h.DB == nil || h.DB.Ping(ctx) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/metrics", h.metrics)
	return mux
}
func (h *HTTP) metrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	tx, err := h.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		http.Error(w, "metrics unavailable", 503)
		return
	}
	defer tx.Rollback(ctx)
	// Buffer a complete successful snapshot; database errors produce 503 instead
	// of stale zeroes or a truncated successful scrape.
	var b strings.Builder
	emit := func(s string, a ...any) { fmt.Fprintf(&b, s, a...) }
	for _, state := range []string{"queued", "running", "completed", "failed", "cancelled"} {
		var count int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM speech_jobs WHERE state=$1`, state).Scan(&count); err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		emit("speech_jobs{state=%q} %d\n", state, count)
	}
	for _, table := range []struct{ name, query string }{
		{"speech_publication_backlog", `SELECT count(*) FROM speech_outbox WHERE published_at IS NULL`},
		{"speech_dead_letters_total", `SELECT count(*) FROM speech_dead_letters`},
		{"speech_summary_publication_backlog", `SELECT count(*) FROM speech_summary_outbox WHERE published_at IS NULL`},
		{"speech_downstream_dead_letters_total", `SELECT count(*) FROM speech_downstream_dead_letters`},
	} {
		var count int64
		if err := tx.QueryRow(ctx, table.query).Scan(&count); err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		emit("%s %d\n", table.name, count)
	}
	if h.BrokerStats != nil {
		pending, ack, err := h.BrokerStats(ctx)
		if err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		emit("speech_broker_pending %d\nspeech_broker_ack_pending %d\n", pending, ack)
	}
	var age float64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(EXTRACT(EPOCH FROM clock_timestamp()-min(accepted_at)),0)::float8 FROM speech_jobs WHERE state='queued'`).Scan(&age); err != nil {
		http.Error(w, "metrics unavailable", 503)
		return
	}
	emit("speech_queue_oldest_seconds %g\n", age)
	for _, stage := range stages {
		var attempts, retries, failed, cancelled int64
		err := tx.QueryRow(ctx, `SELECT count(*),count(*) FILTER(WHERE attempt_number>1),count(*) FILTER(WHERE state='failed'),count(*) FILTER(WHERE reason='cancelled') FROM speech_stage_attempts WHERE stage=$1`, stage).Scan(&attempts, &retries, &failed, &cancelled)
		if err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		emit("speech_stage_attempts_total{stage=%q} %d\n", stage, attempts)
		emit("speech_stage_retries_total{stage=%q} %d\n", stage, retries)
		emit("speech_stage_errors_total{stage=%q} %d\n", stage, failed)
		emit("speech_stage_cancellations_total{stage=%q} %d\n", stage, cancelled)
		var count int64
		var sum float64
		if err = tx.QueryRow(ctx, `SELECT count(*),COALESCE(sum(EXTRACT(EPOCH FROM finished_at-started_at)),0)::float8 FROM speech_stage_attempts WHERE stage=$1 AND finished_at IS NOT NULL`, stage).Scan(&count, &sum); err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		if h.afterStageCount != nil {
			h.afterStageCount(stage)
		}
		for _, bound := range bounds {
			var n int64
			if err = tx.QueryRow(ctx, `SELECT count(*) FROM speech_stage_attempts WHERE stage=$1 AND finished_at IS NOT NULL AND EXTRACT(EPOCH FROM finished_at-started_at)<=$2`, stage, bound).Scan(&n); err != nil {
				http.Error(w, "metrics unavailable", 503)
				return
			}
			emit("speech_stage_duration_seconds_bucket{stage=%q,le=%q} %d\n", stage, strconv.FormatFloat(bound, 'g', -1, 64), n)
		}
		emit("speech_stage_duration_seconds_bucket{stage=%q,le=\"+Inf\"} %d\nspeech_stage_duration_seconds_count{stage=%q} %d\nspeech_stage_duration_seconds_sum{stage=%q} %g\n", stage, count, stage, count, stage, sum)
	}
	// Job-level histograms include recovery/downtime and use measured duration.
	for _, m := range []struct {
		name, expression, condition string
		buckets                     []float64
	}{
		{"speech_queue_wait_seconds", "EXTRACT(EPOCH FROM processing_started_at-accepted_at)", "processing_started_at IS NOT NULL", bounds},
		{"speech_total_rtf", "EXTRACT(EPOCH FROM finished_at-processing_started_at)*1000000/audio_duration_us", "state='completed' AND audio_duration_us>0", []float64{.1, .25, .5, 1, 2, 3, 5, 10, 100}},
	} {
		var n int64
		var sum float64
		if err := tx.QueryRow(ctx, "SELECT count(*),COALESCE(sum("+m.expression+"),0)::float8 FROM speech_jobs WHERE "+m.condition).Scan(&n, &sum); err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		for _, bound := range m.buckets {
			var count int64
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM speech_jobs WHERE "+m.condition+" AND "+m.expression+"<=$1", bound).Scan(&count); err != nil {
				http.Error(w, "metrics unavailable", 503)
				return
			}
			emit("%s_bucket{le=%q} %d\n", m.name, strconv.FormatFloat(bound, 'g', -1, 64), count)
		}
		emit("%s_bucket{le=\"+Inf\"} %d\n%s_count %d\n%s_sum %g\n", m.name, n, m.name, n, m.name, sum)
	}
	for _, kind := range []string{"asr", "diarization"} {
		ready := 0
		if f := h.Models[kind]; f != nil && f() {
			ready = 1
		}
		emit("speech_model_ready{kind=%q} %d\n", kind, ready)
		if f := h.PeakRSS[kind]; f != nil {
			emit("speech_model_peak_rss_bytes{kind=%q} %d\n", kind, f())
		}
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	emit("speech_go_alloc_bytes %d\n", mem.Alloc)
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) == nil {
		seconds := float64(usage.Utime.Sec+usage.Stime.Sec) + float64(usage.Utime.Usec+usage.Stime.Usec)/1e6
		emit("speech_process_cpu_seconds_total %g\n", seconds)
	}
	for _, metric := range []struct{ name, path string }{{"speech_cgroup_memory_bytes", "/sys/fs/cgroup/memory.current"}, {"speech_cgroup_memory_limit_bytes", "/sys/fs/cgroup/memory.max"}} {
		if data, err := os.ReadFile(metric.path); err == nil {
			if value, e := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64); e == nil {
				emit("%s %d\n", metric.name, value)
			}
		}
	}
	if data, err := os.ReadFile("/sys/fs/cgroup/cpu.stat"); err == nil {
		parts := strings.Fields(string(data))
		for i := 0; i+1 < len(parts); i += 2 {
			if parts[i] == "usage_usec" {
				if n, e := strconv.ParseUint(parts[i+1], 10, 64); e == nil {
					emit("speech_cgroup_cpu_seconds_total %g\n", float64(n)/1e6)
				}
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		http.Error(w, "metrics unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}
