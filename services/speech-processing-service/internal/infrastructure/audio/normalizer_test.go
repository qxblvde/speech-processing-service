package audio

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func wavFixture(sampleRate, channels, bits int, frames int) []byte {
	blockAlign := channels * bits / 8
	dataSize := frames * blockAlign
	buf := new(bytes.Buffer)
	buf.WriteString("RIFF")
	_ = binary.Write(buf, binary.LittleEndian, uint32(36+dataSize))
	buf.WriteString("WAVEfmt ")
	_ = binary.Write(buf, binary.LittleEndian, uint32(16))
	_ = binary.Write(buf, binary.LittleEndian, uint16(1))
	_ = binary.Write(buf, binary.LittleEndian, uint16(channels))
	_ = binary.Write(buf, binary.LittleEndian, uint32(sampleRate))
	_ = binary.Write(buf, binary.LittleEndian, uint32(sampleRate*blockAlign))
	_ = binary.Write(buf, binary.LittleEndian, uint16(blockAlign))
	_ = binary.Write(buf, binary.LittleEndian, uint16(bits))
	buf.WriteString("data")
	_ = binary.Write(buf, binary.LittleEndian, uint32(dataSize))
	buf.Write(make([]byte, dataSize))
	return buf.Bytes()
}

func testNormalizer(t *testing.T) (*Normalizer, string) {
	t.Helper()
	temp := t.TempDir()
	n, err := NewNormalizer(Config{TempDir: temp, MaxBytes: 1 << 20, MaxDurationUS: 10_000_000, WindowUS: 3_000_000, OverlapUS: 500_000, MaxWindows: 100})
	if err != nil {
		t.Fatal(err)
	}
	return n, temp
}

func TestPrepareWAVPreservesSourceAndBuildsOffsetWindows(t *testing.T) {
	n, temp := testNormalizer(t)
	source := wavFixture(16_000, 2, 16, 80_000)
	prepared, err := n.Prepare(context.Background(), io.NopCloser(bytes.NewReader(source)))
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Metadata.DurationUS != 5_000_000 || prepared.Metadata.Channels != 2 || prepared.Metadata.SampleRate != 16_000 {
		t.Fatalf("unexpected metadata: %+v", prepared.Metadata)
	}
	if len(prepared.Input.Windows) != 2 || prepared.Input.Windows[0].StartUS != 0 || prepared.Input.Windows[1].StartUS != 2_500_000 || prepared.Input.Windows[1].EndUS != 5_000_000 {
		t.Fatalf("unexpected windows: %+v", prepared.Input.Windows)
	}
	if got, err := os.ReadFile(prepared.Path); err != nil || !bytes.Equal(got, source) {
		t.Fatalf("source changed: err=%v", err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(prepared.Path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary source not cleaned: %v", err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatalf("second close should be safe: %v", err)
	}
	if entries, err := os.ReadDir(temp); err != nil || len(entries) != 0 {
		t.Fatalf("temporary directory leaked: entries=%v err=%v", entries, err)
	}
}

func TestPrepareRejectsInvalidAndExcessiveSources(t *testing.T) {
	cases := []struct {
		name  string
		input []byte
		want  error
	}{
		{"empty", nil, ErrEmptyAudio},
		{"unsupported", append([]byte("NOPE"), make([]byte, 8)...), ErrUnsupportedFormat},
		{"truncated header", []byte("RIFF"), ErrTruncatedAudio},
		{"truncated payload", wavFixture(8_000, 1, 16, 10)[:43], ErrTruncatedAudio},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, _ := testNormalizer(t)
			_, err := n.Prepare(context.Background(), io.NopCloser(bytes.NewReader(tc.input)))
			if !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
		})
	}
	t.Run("byte limit", func(t *testing.T) {
		temp := t.TempDir()
		n, err := NewNormalizer(Config{TempDir: temp, MaxBytes: 40, MaxDurationUS: 10_000_000, WindowUS: 1_000_000, MaxWindows: 100})
		if err != nil {
			t.Fatal(err)
		}
		_, err = n.Prepare(context.Background(), io.NopCloser(bytes.NewReader(wavFixture(8_000, 1, 16, 100))))
		if !errors.Is(err, ErrAudioTooLarge) {
			t.Fatalf("want byte limit error, got %v", err)
		}
		if entries, _ := os.ReadDir(temp); len(entries) != 0 {
			t.Fatal("temporary files leaked after byte limit")
		}
	})
	t.Run("duration limit", func(t *testing.T) {
		temp := t.TempDir()
		n, err := NewNormalizer(Config{TempDir: temp, MaxBytes: 1 << 20, MaxDurationUS: 1_000_000, WindowUS: 1_000_000, MaxWindows: 100})
		if err != nil {
			t.Fatal(err)
		}
		_, err = n.Prepare(context.Background(), io.NopCloser(bytes.NewReader(wavFixture(8_000, 1, 16, 16_000))))
		if !errors.Is(err, ErrDurationTooLong) {
			t.Fatalf("want duration limit error, got %v", err)
		}
		if entries, _ := os.ReadDir(temp); len(entries) != 0 {
			t.Fatal("temporary files leaked after duration limit")
		}
	})
}

func TestPrepareHonorsCancellation(t *testing.T) {
	n, temp := testNormalizer(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.Prepare(ctx, io.NopCloser(bytes.NewReader(wavFixture(8_000, 1, 16, 10)))); !errors.Is(err, context.Canceled) {
		t.Fatalf("want cancellation, got %v", err)
	}
	if entries, err := os.ReadDir(temp); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected temp entries after cancellation: %v %v", entries, err)
	}
}

func TestPrepareClosesBlockedSourceWhenContextIsCancelled(t *testing.T) {
	n, _ := testNormalizer(t)
	source := newBlockingReadCloser()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := n.Prepare(ctx, source)
		result <- err
	}()
	<-source.readStarted
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Prepare did not return after cancellation closed its source")
	}
}

func TestPrepareRejectsWindowManifestOverLimit(t *testing.T) {
	temp := t.TempDir()
	n, err := NewNormalizer(Config{TempDir: temp, MaxBytes: 1 << 20, MaxDurationUS: 10_000_000, WindowUS: 1_000_000, MaxWindows: 2})
	if err != nil {
		t.Fatal(err)
	}
	_, err = n.Prepare(context.Background(), io.NopCloser(bytes.NewReader(wavFixture(8_000, 1, 16, 24_000))))
	if !errors.Is(err, ErrTooManyWindows) {
		t.Fatalf("want window limit error, got %v", err)
	}
	if entries, _ := os.ReadDir(temp); len(entries) != 0 {
		t.Fatal("temporary files leaked after window limit")
	}
}

func TestPrepareRejectsRIFFBoundaryMismatch(t *testing.T) {
	valid := wavFixture(8_000, 1, 16, 100)
	short := append([]byte(nil), valid...)
	binary.LittleEndian.PutUint32(short[4:8], 4)
	cases := map[string][]byte{
		"declared short": short,
		"trailing chunk": append(append([]byte(nil), valid...), []byte("JUNK\x00\x00\x00\x00")...),
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			n, _ := testNormalizer(t)
			if _, err := n.Prepare(context.Background(), io.NopCloser(bytes.NewReader(input))); err == nil {
				t.Fatal("expected malformed RIFF boundary to be rejected")
			}
		})
	}
}

func TestPrepareRemovesPartialFileOnReadError(t *testing.T) {
	n, temp := testNormalizer(t)
	if _, err := n.Prepare(context.Background(), &brokenReadCloser{}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want reader error, got %v", err)
	}
	if entries, err := os.ReadDir(temp); err != nil || len(entries) != 0 {
		t.Fatalf("partial file leaked: %v %v", entries, err)
	}
}

type brokenReadCloser struct{}

func (brokenReadCloser) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (brokenReadCloser) Close() error             { return nil }

type blockingReadCloser struct {
	readStarted chan struct{}
	closed      chan struct{}
}

func newBlockingReadCloser() *blockingReadCloser {
	return &blockingReadCloser{readStarted: make(chan struct{}), closed: make(chan struct{})}
}

func (r *blockingReadCloser) Read([]byte) (int, error) {
	select {
	case <-r.readStarted:
	default:
		close(r.readStarted)
	}
	<-r.closed
	return 0, os.ErrClosed
}

func (r *blockingReadCloser) Close() error {
	select {
	case <-r.closed:
	default:
		close(r.closed)
	}
	return nil
}
