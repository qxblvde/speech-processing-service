package application

import (
	"context"
	"io"
	"time"
)

type VersionedObject struct {
	Key, Version string
	Modified     time.Time
}

type VersionInventory interface {
	ListVersions(context.Context, string) ([]VersionedObject, error)
}

// VersionedStorage never substitutes latest for an unknown/absent VersionID.
type VersionedStorage interface {
	PutVersion(context.Context, string, io.Reader) (string, error)
	GetVersion(context.Context, string, string) (io.ReadCloser, error)
	DeleteVersion(context.Context, string, string) error
}
