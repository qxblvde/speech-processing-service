package audio

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"
)

// streamingWAV emits a real non-sparse WAV with differing channel/sample bytes.
// Its memory is independent of duration; only the 44-byte header is retained.
type streamingWAV struct {
	header [44]byte
	length int64
	pos    int64
	closed bool
}

func newStreamingWAV(seconds int64) *streamingWAV {
	const rate, channels, bits = 16000, 2, 16
	r := &streamingWAV{length: 44 + seconds*rate*channels*bits/8}
	copy(r.header[:], wavFixture(rate, channels, bits, 0))
	binary.LittleEndian.PutUint32(r.header[4:8], uint32(r.length-8))
	binary.LittleEndian.PutUint32(r.header[40:44], uint32(r.length-44))
	return r
}

func (r *streamingWAV) Read(p []byte) (int, error) {
	if r.pos == r.length {
		return 0, io.EOF
	}
	if int64(len(p)) > r.length-r.pos {
		p = p[:r.length-r.pos]
	}
	for i := range p {
		position := r.pos + int64(i)
		if position < 44 {
			p[i] = r.header[position]
		} else {
			// Periodic sample pattern; no full source or scratch slice allocation.
			p[i] = byte((position - 44) % 251)
		}
	}
	r.pos += int64(len(p))
	return len(p), nil
}

// Read and Close are serialized by Prepare except cancellation tests, which
// use a separate concurrent Close-safe source below.
func (r *streamingWAV) Close() error { r.closed = true; return nil }

func completionNormalizer(t *testing.T, seconds int64) (*Normalizer, string) {
	t.Helper()
	temp := t.TempDir()
	n, err := NewNormalizer(Config{TempDir: temp, MaxBytes: 1 << 30,
		MaxDurationUS: seconds * 1_000_000, WindowUS: 900_000_000,
		OverlapUS: 30_000_000, MaxWindows: 100})
	if err != nil {
		t.Fatal(err)
	}
	return n, temp
}

func assertEmptyTemp(t *testing.T, temp string) {
	t.Helper()
	entries, err := os.ReadDir(temp)
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary files leaked: %v, %v", entries, err)
	}
}

// verifyPrepared reads both sides in bounded blocks; neither checksum holds
// the source in RAM. Called outside the Prepare memory sampling interval.
func verifyPrepared(t *testing.T, p *Prepared, source *streamingWAV, seconds int64) string {
	t.Helper()
	if !source.closed || source.pos != source.length {
		t.Fatalf("source not consumed and closed: %+v", source)
	}
	if p.Metadata != (Metadata{DurationUS: seconds * 1_000_000, SampleRate: 16000,
		Channels: 2, BitsPerSample: 16, AudioFormat: 1}) {
		t.Fatalf("metadata: %+v", p.Metadata)
	}
	if p.Input.Path != p.Path || p.Input.DurationUS != p.Metadata.DurationUS ||
		p.Input.SampleRate != 16000 || p.Input.Channels != 2 || p.Input.BitsPerSample != 16 {
		t.Fatalf("input metadata differs: %+v", p.Input)
	}
	f, err := os.Open(p.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() != source.length {
		t.Fatalf("source size: %v %v", info, err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("source permissions: %v", info.Mode())
	}
	actual, expected := sha256.New(), sha256.New()
	if _, err := io.Copy(actual, f); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(expected, newStreamingWAV(seconds)); err != nil {
		t.Fatal(err)
	}
	if string(actual.Sum(nil)) != string(expected.Sum(nil)) {
		t.Fatal("source bytes changed")
	}
	if seconds == 7200 {
		// Exact ADR windows: 15 minutes with 30 seconds of overlap, original
		// recording origin; the final window is clipped to the 2-hour source.
		starts := []int64{0, 870, 1740, 2610, 3480, 4350, 5220, 6090, 6960}
		if len(p.Input.Windows) != len(starts) {
			t.Fatalf("two-hour windows: %+v", p.Input.Windows)
		}
		for i, start := range starts {
			w := p.Input.Windows[i]
			end := start + 900
			if end > 7200 {
				end = 7200
			}
			if w.Index != i || w.StartUS != start*1_000_000 || w.EndUS != end*1_000_000 || w.OverlapUS != 30_000_000 {
				t.Fatalf("window %d: %+v", i, w)
			}
			if i > 0 && p.Input.Windows[i-1].EndUS-w.StartUS != 30_000_000 {
				t.Fatalf("gap or wrong overlap at window %d", i)
			}
		}
	} else if len(p.Input.Windows) != 1 || p.Input.Windows[0].StartUS != 0 || p.Input.Windows[0].EndUS != seconds*1_000_000 {
		t.Fatalf("short source origin: %+v", p.Input.Windows)
	}
	t.Logf("preserved source: bytes=%d sha256=%x windows=%d", info.Size(), actual.Sum(nil), len(p.Input.Windows))
	return hex.EncodeToString(actual.Sum(nil))
}

func TestPreparationCompletionLimitsAndFailures(t *testing.T) {
	for _, name := range []string{"byte", "duration", "window", "corrupt", "truncated", "interrupted"} {
		t.Run(name, func(t *testing.T) {
			source := newStreamingWAV(2)
			temp := t.TempDir()
			config := Config{TempDir: temp, MaxBytes: source.length, MaxDurationUS: 2_000_000,
				WindowUS: 1_000_000, OverlapUS: 100_000, MaxWindows: 3}
			var input io.ReadCloser = source
			var want error
			switch name {
			case "byte":
				config.MaxBytes--
				want = ErrAudioTooLarge
			case "duration":
				config.MaxDurationUS--
				want = ErrDurationTooLong
			case "window":
				config.MaxWindows = 2
				want = ErrTooManyWindows
			case "corrupt":
				source.header[8] = '!'
				want = ErrUnsupportedFormat
			case "truncated":
				source.length-- // Header still declares the original length.
				want = ErrTruncatedAudio
			case "interrupted":
				input = &interruptedSource{source: source}
				want = io.ErrUnexpectedEOF
			}
			n, err := NewNormalizer(config)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n.Prepare(context.Background(), input); !errors.Is(err, want) {
				t.Fatalf("want %v, got %v", want, err)
			}
			if !source.closed {
				t.Fatal("source not closed on error")
			}
			assertEmptyTemp(t, temp)
		})
	}
	t.Run("exact limits accepted", func(t *testing.T) {
		source := newStreamingWAV(2)
		temp := t.TempDir()
		n, err := NewNormalizer(Config{TempDir: temp, MaxBytes: source.length, MaxDurationUS: 2_000_000,
			WindowUS: 1_000_000, MaxWindows: 2})
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Prepare(context.Background(), source)
		if err != nil {
			t.Fatal(err)
		}
		if !source.closed || len(p.Input.Windows) != 2 {
			t.Fatal("exact limits did not preserve source lifecycle/windows")
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		assertEmptyTemp(t, temp)
	})
}

type interruptedSource struct{ source *streamingWAV }

func (s *interruptedSource) Read(p []byte) (int, error) {
	if s.source.pos > 0 {
		return 0, io.ErrUnexpectedEOF
	}
	return s.source.Read(p)
}
func (s *interruptedSource) Close() error { return s.source.Close() }

type stalledSource struct {
	source  *streamingWAV
	blocked chan struct{}
	closed  chan struct{}
	exited  chan struct{}
	once    sync.Once
}

func (s *stalledSource) Read(p []byte) (int, error) {
	if s.source.pos == 0 {
		return s.source.Read(p) // Write one real block before stalling.
	}
	close(s.blocked)
	<-s.closed
	close(s.exited)
	return 0, os.ErrClosed
}
func (s *stalledSource) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

func TestPreparationMidStreamCancellationAndCleanup(t *testing.T) {
	// Repeated synchronized cancellations exercise both the source Close and
	// Prepare watcher. This source has no producer goroutine of its own.
	before := runtime.NumGoroutine()
	var maxLatency time.Duration
	for i := 0; i < 30; i++ {
		n, temp := completionNormalizer(t, 7200)
		source := &stalledSource{source: newStreamingWAV(7200), blocked: make(chan struct{}),
			closed: make(chan struct{}), exited: make(chan struct{})}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { _, err := n.Prepare(ctx, source); done <- err }()
		select {
		case <-source.blocked:
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatal("source did not enter blocked read")
		}
		entries, err := os.ReadDir(temp)
		if err != nil || len(entries) != 1 {
			cancel()
			t.Fatalf("no mid-stream spool: %v %v", entries, err)
		}
		started := time.Now()
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Prepare goroutine leaked after cancellation")
		}
		select {
		case <-source.exited:
		default:
			t.Fatal("blocked reader did not exit")
		}
		assertEmptyTemp(t, temp)
		latency := time.Since(started)
		if latency > maxLatency {
			maxLatency = latency
		}
		if source.source.pos != 32768 {
			t.Fatalf("cancellation did not follow first spool block: %d bytes", source.source.pos)
		}
	}
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("cancellation watchers did not settle: before=%d after=%d", before, after)
	}
	t.Logf("CANCELLATION_METRICS iterations=30 consumed_bytes_each=32768 max_latency=%s goroutines_before=%d goroutines_settled=%d", maxLatency, before, runtime.NumGoroutine())
}
