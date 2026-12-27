package application

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	domainerrors "audio-ingest-service/internal/domain/errors"
	"github.com/google/uuid"
)

var ErrUploadConflict = errors.New("idempotency key conflicts with upload")

type V2UploadInput struct {
	OwnerID, WorkspaceID, IdempotencyKey, Language string
	Anonymous, Mixed                               bool
	File                                           io.Reader
}
type V2UploadResult struct {
	AudioID   string  `json:"audio_id"`
	SessionID *string `json:"session_id"`
	JobID     string  `json:"job_id"`
	Version   string  `json:"processing_version"`
	StatusURL string  `json:"status_url"`
}
type V2UploadRepository interface {
	Submit(context.Context, V2UploadInput) (V2UploadResult, error)
	Session(context.Context, string, string) (map[string]any, error)
	Original(context.Context, string, string) (io.ReadCloser, error)
}
type V2UploadService struct {
	Repository V2UploadRepository
	Access     WorkspaceAccessChecker
}

func (s *V2UploadService) Upload(ctx context.Context, in V2UploadInput) (V2UploadResult, error) {
	var empty V2UploadResult
	owner, err := uuid.Parse(in.OwnerID)
	if err != nil || owner.String() != in.OwnerID || in.File == nil || strings.TrimSpace(in.IdempotencyKey) != in.IdempotencyKey || len(in.IdempotencyKey) == 0 || len(in.IdempotencyKey) > 128 || strings.ContainsAny(in.IdempotencyKey, "\x00\r\n") {
		return empty, invalidInput("valid owner, file and Idempotency-Key required")
	}
	if in.Language != "" && in.Language != "ru" && in.Language != "en" || in.Mixed && in.Language != "" {
		return empty, invalidInput("invalid language options")
	}
	if s.Repository == nil {
		return empty, errors.New("V2 upload unavailable")
	}
	if in.Anonymous {
		if in.WorkspaceID != "" {
			return empty, invalidInput("anonymous upload has no workspace")
		}
	} else {
		workspace, e := uuid.Parse(in.WorkspaceID)
		if e != nil {
			return empty, invalidInput("valid workspace required")
		}
		in.WorkspaceID = workspace.String()
		if s.Access == nil {
			return empty, errors.New("workspace authorization unavailable")
		}
		allowed, e := s.Access.CanUpload(ctx, in.WorkspaceID, in.OwnerID)
		if e != nil {
			return empty, e
		}
		if !allowed {
			return empty, domainerrors.ErrForbidden
		}
	}
	return s.Repository.Submit(ctx, in)
}

func invalidInput(message string) error {
	return fmt.Errorf("%w: %s", domainerrors.ErrInvalidInput, message)
}
