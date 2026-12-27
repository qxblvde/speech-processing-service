package handler

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
)

// MultipartReader never invokes ReadForm/ParseMultipartForm, so net/http cannot
// spill to an unattributable multipart-* file. Metadata may follow the audio.
func readUploadForm(ctx context.Context, r *http.Request) (file *os.File, fields map[string]string, err error) {
	reader, err := r.MultipartReader()
	if err != nil {
		return nil, nil, err
	}
	fields = map[string]string{}
	var metadataBytes int64
	var opened *os.File
	defer func() {
		if err != nil && opened != nil {
			opened.Close()
		}
	}()
	for count := 0; ; count++ {
		if err = ctx.Err(); err != nil {
			return nil, nil, err
		}
		var partErr error
		part, partErr := reader.NextPart()
		if partErr == io.EOF {
			break
		}
		if partErr != nil {
			return nil, nil, partErr
		}
		if count >= 32 {
			part.Close()
			return nil, nil, errors.New("too many multipart fields")
		}
		if part.FormName() == "audio" && part.FileName() != "" {
			if file != nil {
				part.Close()
				return nil, nil, errors.New("duplicate audio")
			}
			file, err = workspacecleanup.CreateUploadFile(ctx, "audio")
			if err != nil {
				part.Close()
				return nil, nil, err
			}
			opened = file
			var n int64
			n, err = io.CopyBuffer(file, io.LimitReader(part, (1<<30)+1), make([]byte, 32768))
			part.Close()
			if err != nil {
				return nil, nil, err
			}
			if n > 1<<30 {
				return nil, nil, errors.New("audio exceeds byte limit")
			}
		} else {
			name := part.FormName()
			remaining := (1 << 20) - metadataBytes
			var b []byte
			b, err = io.ReadAll(io.LimitReader(part, remaining+1))
			part.Close()
			if err != nil {
				return nil, nil, err
			}
			metadataBytes += int64(len(b))
			if metadataBytes > 1<<20 {
				return nil, nil, errors.New("multipart metadata limit")
			}
			if _, exists := fields[name]; exists {
				return nil, nil, errors.New("duplicate multipart field")
			}
			fields[name] = string(b)
		}
	}
	if file == nil {
		return nil, nil, errors.New("audio required")
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return nil, nil, err
	}
	return file, fields, nil
}
