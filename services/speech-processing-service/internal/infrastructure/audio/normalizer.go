package audio

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
)

var (
	ErrAudioTooLarge      = errors.New("audio exceeds configured byte limit")
	ErrDurationTooLong    = errors.New("audio exceeds configured duration limit")
	ErrEmptyAudio         = errors.New("audio is empty")
	ErrUnsupportedFormat  = errors.New("unsupported or invalid audio format")
	ErrTruncatedAudio     = errors.New("audio data is truncated")
	ErrInvalidAudioConfig = errors.New("invalid audio normalizer configuration")
	ErrTooManyWindows     = errors.New("audio window manifest exceeds configured limit")
)

type Config struct {
	TempDir       string
	MaxBytes      int64
	MaxDurationUS int64
	WindowUS      int64
	OverlapUS     int64
	MaxWindows    int64
}

type Metadata struct {
	DurationUS    int64
	SampleRate    int
	Channels      int
	BitsPerSample int
	AudioFormat   uint16
}

type Prepared struct {
	Path     string
	Metadata Metadata
	Input    application.AudioInput
	cleanup  func() error
	once     sync.Once
	closeErr error
}

func (p *Prepared) Close() error {
	if p == nil {
		return nil
	}
	p.once.Do(func() { p.closeErr = p.cleanup() })
	return p.closeErr
}

type Normalizer struct {
	config Config
}

func NewNormalizer(config Config) (*Normalizer, error) {
	if config.MaxBytes <= 0 || config.MaxDurationUS <= 0 || config.WindowUS <= 0 ||
		config.OverlapUS < 0 || config.OverlapUS >= config.WindowUS || config.MaxWindows <= 0 {
		return nil, ErrInvalidAudioConfig
	}
	return &Normalizer{config: config}, nil
}

// Prepare spools the source to controlled temporary storage. It never reads
// the complete source into memory and removes the temporary directory on Close.
func (n *Normalizer) Prepare(ctx context.Context, source io.ReadCloser) (*Prepared, error) {
	defer source.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	readDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = source.Close()
		case <-readDone:
		}
	}()
	defer close(readDone)
	dir, err := workspacecleanup.TempDir(ctx, n.config.TempDir, "dictai-audio-")
	if err != nil {
		return nil, fmt.Errorf("create audio temp dir: %w", err)
	}
	cleanup := func() error { return os.RemoveAll(dir) }
	path := filepath.Join(dir, "source.audio")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		_ = cleanup()
		return nil, fmt.Errorf("create audio source: %w", err)
	}

	written, copyErr := copyContext(ctx, file, io.LimitReader(source, n.config.MaxBytes+1))
	closeErr := file.Close()
	if copyErr != nil {
		_ = cleanup()
		return nil, copyErr
	}
	if closeErr != nil {
		_ = cleanup()
		return nil, fmt.Errorf("close audio source: %w", closeErr)
	}
	if written == 0 {
		_ = cleanup()
		return nil, ErrEmptyAudio
	}
	if written > n.config.MaxBytes {
		_ = cleanup()
		return nil, ErrAudioTooLarge
	}

	metadata, err := inspectWAV(path)
	if err != nil {
		_ = cleanup()
		return nil, err
	}
	if metadata.DurationUS > n.config.MaxDurationUS {
		_ = cleanup()
		return nil, ErrDurationTooLong
	}
	windows, err := makeWindows(metadata.DurationUS, n.config.WindowUS, n.config.OverlapUS, n.config.MaxWindows)
	if err != nil {
		_ = cleanup()
		return nil, err
	}
	return &Prepared{
		Path: path, Metadata: metadata,
		Input: application.AudioInput{
			Path: path, DurationUS: metadata.DurationUS, SampleRate: metadata.SampleRate,
			Channels: metadata.Channels, BitsPerSample: metadata.BitsPerSample, Windows: windows,
		},
		cleanup: cleanup,
	}, nil
}

func copyContext(ctx context.Context, dst io.Writer, src io.Reader) (int64, error) {
	var written int64
	buffer := make([]byte, 32*1024)
	for {
		if err := ctx.Err(); err != nil {
			return written, err
		}
		read, readErr := src.Read(buffer)
		if read > 0 {
			count, writeErr := dst.Write(buffer[:read])
			written += int64(count)
			if writeErr != nil {
				return written, fmt.Errorf("write audio source: %w", writeErr)
			}
			if count != read {
				return written, io.ErrShortWrite
			}
		}
		if readErr == io.EOF {
			return written, nil
		}
		if err := ctx.Err(); err != nil {
			return written, err
		}
		if readErr != nil {
			return written, fmt.Errorf("read audio source: %w", readErr)
		}
	}
}

func inspectWAV(path string) (Metadata, error) {
	file, err := os.Open(path)
	if err != nil {
		return Metadata{}, fmt.Errorf("open audio source: %w", err)
	}
	defer file.Close()
	header := make([]byte, 12)
	if _, err := io.ReadFull(file, header); err != nil {
		return Metadata{}, ErrTruncatedAudio
	}
	if string(header[0:4]) != "RIFF" || string(header[8:12]) != "WAVE" {
		return Metadata{}, ErrUnsupportedFormat
	}
	var metadata Metadata
	var dataSize uint32
	var riffEnd int64
	if riffSize := int64(binary.LittleEndian.Uint32(header[4:8])); riffSize < 4 {
		return Metadata{}, ErrUnsupportedFormat
	} else {
		riffEnd = 8 + riffSize
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return Metadata{}, err
	}
	if fileInfo.Size() != riffEnd {
		return Metadata{}, ErrTruncatedAudio
	}
	var byteRate uint32
	var blockAlignment uint16
	seenFormat := false
	for {
		position, err := file.Seek(0, io.SeekCurrent)
		if err != nil || position > riffEnd {
			return Metadata{}, ErrTruncatedAudio
		}
		if position == riffEnd {
			break
		}
		if riffEnd-position < 8 {
			return Metadata{}, ErrTruncatedAudio
		}
		chunk := make([]byte, 8)
		if _, err := io.ReadFull(file, chunk); err != nil {
			return Metadata{}, ErrTruncatedAudio
		}
		size := int64(binary.LittleEndian.Uint32(chunk[4:8]))
		paddedSize := size + size%2
		if size < 0 || paddedSize > riffEnd-(position+8) {
			return Metadata{}, ErrUnsupportedFormat
		}
		switch string(chunk[0:4]) {
		case "fmt ":
			if size < 16 || seenFormat {
				return Metadata{}, ErrUnsupportedFormat
			}
			seenFormat = true
			fmtData := make([]byte, 16)
			if _, err := io.ReadFull(file, fmtData); err != nil {
				return Metadata{}, ErrTruncatedAudio
			}
			metadata.AudioFormat = binary.LittleEndian.Uint16(fmtData[0:2])
			metadata.Channels = int(binary.LittleEndian.Uint16(fmtData[2:4]))
			metadata.SampleRate = int(binary.LittleEndian.Uint32(fmtData[4:8]))
			byteRate = binary.LittleEndian.Uint32(fmtData[8:12])
			blockAlignment = binary.LittleEndian.Uint16(fmtData[12:14])
			metadata.BitsPerSample = int(binary.LittleEndian.Uint16(fmtData[14:16]))
			if metadata.AudioFormat != 1 && metadata.AudioFormat != 3 {
				return Metadata{}, ErrUnsupportedFormat
			}
			if metadata.Channels <= 0 || metadata.SampleRate <= 0 || metadata.BitsPerSample <= 0 {
				return Metadata{}, ErrUnsupportedFormat
			}
			if err := skipExact(file, size-16); err != nil {
				return Metadata{}, ErrTruncatedAudio
			}
		case "data":
			if dataSize != 0 {
				return Metadata{}, ErrUnsupportedFormat
			}
			dataSize = uint32(size)
			if err := skipExact(file, size); err != nil {
				return Metadata{}, ErrTruncatedAudio
			}
		default:
			if err := skipExact(file, size); err != nil {
				return Metadata{}, ErrTruncatedAudio
			}
		}
		if size%2 != 0 {
			if err := skipExact(file, 1); err != nil {
				return Metadata{}, ErrTruncatedAudio
			}
		}
	}
	if !seenFormat || metadata.SampleRate == 0 || metadata.Channels == 0 || dataSize == 0 {
		return Metadata{}, ErrUnsupportedFormat
	}
	if metadata.AudioFormat == 1 && metadata.BitsPerSample != 8 && metadata.BitsPerSample != 16 && metadata.BitsPerSample != 24 && metadata.BitsPerSample != 32 {
		return Metadata{}, ErrUnsupportedFormat
	}
	if metadata.AudioFormat == 3 && metadata.BitsPerSample != 32 && metadata.BitsPerSample != 64 {
		return Metadata{}, ErrUnsupportedFormat
	}
	blockAlign := metadata.Channels * metadata.BitsPerSample / 8
	if blockAlign <= 0 || int(blockAlignment) != blockAlign || byteRate != uint32(metadata.SampleRate*blockAlign) || dataSize%uint32(blockAlign) != 0 {
		return Metadata{}, ErrUnsupportedFormat
	}
	frames := uint64(dataSize) / uint64(blockAlign)
	metadata.DurationUS = int64(frames * 1_000_000 / uint64(metadata.SampleRate))
	if metadata.DurationUS <= 0 {
		return Metadata{}, ErrUnsupportedFormat
	}
	return metadata, nil
}

func skipExact(reader io.Reader, bytes int64) error {
	if bytes < 0 {
		return ErrUnsupportedFormat
	}
	_, err := io.CopyN(io.Discard, reader, bytes)
	if errors.Is(err, io.EOF) {
		return ErrTruncatedAudio
	}
	return err
}

func makeWindows(durationUS, windowUS, overlapUS, maxWindows int64) ([]application.AudioWindow, error) {
	step := windowUS - overlapUS
	count := (durationUS + step - 1) / step
	if count > maxWindows {
		return nil, ErrTooManyWindows
	}
	windows := make([]application.AudioWindow, 0, count)
	for start, index := int64(0), 0; start < durationUS; start, index = start+step, index+1 {
		end := start + windowUS
		if end > durationUS {
			end = durationUS
		}
		windows = append(windows, application.AudioWindow{Index: index, StartUS: start, EndUS: end, OverlapUS: overlapUS})
	}
	return windows, nil
}
