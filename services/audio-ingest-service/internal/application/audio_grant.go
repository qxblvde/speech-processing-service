package application

import (
	"context"
)

// AudioGrant is an upload-time, server-owned permission, not a job or a bearer
// token. The audio UUID is its lookup reference. Callers come from server policy.
type AudioGrant struct {
	AudioID     string
	OwnerID     string
	WorkspaceID string
	ObjectKey   string
	Callers     []string
	Revoked     bool
}

type AudioGrantRepository interface {
	Register(context.Context, AudioGrant) error
	Lookup(context.Context, string) (*AudioGrant, error)
	RevokeKey(context.Context, string) error
}
