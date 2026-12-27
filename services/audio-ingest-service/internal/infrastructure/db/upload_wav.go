package db

import (
	"encoding/binary"
	"io"
	"os"
)

// The accepted CPU normalizer supports PCM/IEEE-float RIFF WAVE. Keep the
// producer boundary equally strict so unsupported input never creates a job.
func validateUploadWAV(f *os.File, size int64) error {
	bad := func() error { return invalidAudio("unsupported_or_invalid_audio") }
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	var header [12]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return bad()
	}
	if string(header[:4]) != "RIFF" || string(header[8:]) != "WAVE" || int64(binary.LittleEndian.Uint32(header[4:8]))+8 != size {
		return bad()
	}
	var format, channels, bits, alignment uint16
	var rate, byteRate uint32
	var data int64
	var seenFormat, seenData bool
	for pos := int64(12); pos < size; {
		var chunk [8]byte
		if size-pos < 8 {
			return bad()
		}
		if _, err := io.ReadFull(f, chunk[:]); err != nil {
			return bad()
		}
		pos += 8
		n := int64(binary.LittleEndian.Uint32(chunk[4:]))
		padded := n + n%2
		if padded > size-pos {
			return bad()
		}
		switch string(chunk[:4]) {
		case "fmt ":
			if seenFormat || n < 16 {
				return bad()
			}
			seenFormat = true
			var b [16]byte
			if _, err := io.ReadFull(f, b[:]); err != nil {
				return bad()
			}
			format = binary.LittleEndian.Uint16(b[:2])
			channels = binary.LittleEndian.Uint16(b[2:4])
			rate = binary.LittleEndian.Uint32(b[4:8])
			byteRate = binary.LittleEndian.Uint32(b[8:12])
			alignment = binary.LittleEndian.Uint16(b[12:14])
			bits = binary.LittleEndian.Uint16(b[14:])
			if _, err := f.Seek(padded-16, io.SeekCurrent); err != nil {
				return err
			}
		case "data":
			if seenData {
				return bad()
			}
			seenData = true
			data = n
			if _, err := f.Seek(padded, io.SeekCurrent); err != nil {
				return err
			}
		default:
			if _, err := f.Seek(padded, io.SeekCurrent); err != nil {
				return err
			}
		}
		pos += padded
	}
	align := uint64(channels) * uint64(bits) / 8
	if !seenFormat || !seenData || data == 0 || channels < 1 || channels > 8 || rate < 8000 || rate > 192000 || align == 0 || uint64(alignment) != align || uint64(byteRate) != uint64(rate)*align || uint64(data)%align != 0 {
		return bad()
	}
	if format == 1 {
		if bits != 8 && bits != 16 && bits != 24 && bits != 32 {
			return bad()
		}
	} else if format == 3 {
		if bits != 32 && bits != 64 {
			return bad()
		}
	} else {
		return bad()
	}
	frames := uint64(data) / align
	if frames > uint64(rate)*7200 {
		return invalidAudio("duration_limit_exceeded")
	}
	if frames*1000000/uint64(rate) == 0 {
		return bad()
	}
	return nil
}
