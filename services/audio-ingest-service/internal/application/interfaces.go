package application

import (
	"context"
	"io"
)

type Storage interface {
	Put(ctx context.Context, objectKey string, body io.Reader) error
	Get(ctx context.Context, objectKey string) (io.ReadCloser, error)
	Delete(ctx context.Context, objectKey string) error
}

type WorkspaceAccessChecker interface {
	CanUpload(ctx context.Context, workspaceID, userID string) (bool, error)
}
