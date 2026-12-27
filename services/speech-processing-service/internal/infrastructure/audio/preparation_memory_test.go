//go:build darwin || linux

package audio

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type preparationMeasurement struct {
	Seconds           int64  `json:"seconds"`
	SourceBytes       int64  `json:"source_bytes"`
	SourceSHA256      string `json:"source_sha256"`
	PrepareNS         int64  `json:"prepare_ns"`
	BaselineHeap      uint64 `json:"baseline_heap_bytes"`
	SampledPeakHeap   uint64 `json:"sampled_peak_heap_bytes"`
	TotalAllocated    uint64 `json:"prepare_total_alloc_bytes"`
	ProcessPeakRSS    int64  `json:"process_peak_rss_bytes"`
	Windows           int    `json:"windows"`
	GoroutinesBefore  int    `json:"goroutines_before"`
	GoroutinesSettled int    `json:"goroutines_settled"`
}

// Each measurement uses a fresh process to avoid inherited high-water RSS,
// warmed heap growth and the race detector confusing the short/long comparison.
func TestPreparationLongRecordingAndMemory(t *testing.T) {
	var short, long uint64
	for _, seconds := range []int64{30, 7200} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestPreparationMemoryProbe$", "-test.v")
		cmd.Env = append(os.Environ(), "DICTAI_AUDIO_PROBE_SECONDS="+strconv.FormatInt(seconds, 10))
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("probe %d: %v\n%s", seconds, err, output)
		}
		var m preparationMeasurement
		found := false
		scanner := bufio.NewScanner(strings.NewReader(string(output)))
		for scanner.Scan() {
			if data, ok := strings.CutPrefix(scanner.Text(), "AUDIO_PREP_METRICS "); ok {
				if err := json.Unmarshal([]byte(data), &m); err != nil {
					t.Fatal(err)
				}
				found = true
			}
		}
		if err := scanner.Err(); err != nil || !found {
			t.Fatalf("missing metrics: %v\n%s", err, output)
		}
		rss := cmd.ProcessState.SysUsage().(*syscall.Rusage).Maxrss
		if runtime.GOOS == "linux" {
			rss *= 1024
		}
		m.ProcessPeakRSS = rss
		if m.Seconds != seconds || m.SourceBytes != 44+seconds*64000 {
			t.Fatalf("wrong child fixture: %+v", m)
		}
		if seconds == 30 {
			short = m.TotalAllocated
		} else {
			long = m.TotalAllocated
		}
		if m.SampledPeakHeap-m.BaselineHeap > 8<<20 || m.TotalAllocated > 8<<20 {
			t.Fatalf("spool/inspect memory exceeds 8 MiB test allowance: %+v", m)
		}
		data, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("AUDIO_PREP_METRICS %s", data)
	}
	// Source duration grows 240x. Allow scheduler/runtime noise, not a recording
	// sized allocation. RSS is evidence, not a portable test threshold.
	if long > short+(1<<20) {
		t.Fatalf("Prepare allocations scale with duration: short=%d long=%d", short, long)
	}
}

func TestPreparationMemoryProbe(t *testing.T) {
	value := os.Getenv("DICTAI_AUDIO_PROBE_SECONDS")
	if value == "" {
		t.Skip("isolated measurement helper; invoked by TestPreparationLongRecordingAndMemory")
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || (seconds != 30 && seconds != 7200) {
		t.Fatal("probe must be 30 or 7200 seconds")
	}
	n, temp := completionNormalizer(t, 7200)
	source := newStreamingWAV(seconds)
	runtime.GC()
	beforeGoroutines := runtime.NumGoroutine()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	peak := before.HeapAlloc
	stop, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > peak {
					peak = m.HeapAlloc
				}
			}
		}
	}()
	start := time.Now()
	p, prepareErr := n.Prepare(context.Background(), source)
	elapsed := time.Since(start)
	close(stop)
	<-sampled // Join sampler before reading its peak.
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > peak {
		peak = after.HeapAlloc
	}
	if prepareErr != nil {
		t.Fatal(prepareErr)
	}
	t.Cleanup(func() { _ = p.Close() })
	digest := verifyPrepared(t, p, source, seconds)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal("Close is not idempotent:", err)
	}
	assertEmptyTemp(t, temp)
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > beforeGoroutines && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	settled := runtime.NumGoroutine()
	if settled > beforeGoroutines {
		t.Fatalf("Prepare watcher did not settle: before=%d after=%d", beforeGoroutines, settled)
	}
	m := preparationMeasurement{Seconds: seconds, SourceBytes: source.length,
		SourceSHA256: digest, PrepareNS: elapsed.Nanoseconds(), BaselineHeap: before.HeapAlloc,
		SampledPeakHeap: peak, TotalAllocated: after.TotalAlloc - before.TotalAlloc,
		Windows: len(p.Input.Windows), GoroutinesBefore: beforeGoroutines,
		GoroutinesSettled: settled}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout.WriteString("AUDIO_PREP_METRICS " + string(data) + "\n")
}
