package workspacecleanup

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
)

type tempWorkspaceKey struct{}

var workspaceUUID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)

func WithWorkspace(ctx context.Context, w string) context.Context {
	return context.WithValue(ctx, tempWorkspaceKey{}, w)
}
func TempDir(ctx context.Context, parent, prefix string) (string, error) {
	w, _ := ctx.Value(tempWorkspaceKey{}).(string)
	if w != "" {
		if !validScope(w) {
			return "", errors.New("invalid workspace temp scope")
		}
		prefix = tempPrefix(w)
	}
	return os.MkdirTemp(parent, prefix)
}

// CleanupTemp operates only in the service-owned TMPDIR. Unknown historical
// user-data scratch directories block completion and require explicit mapping.
func CleanupTemp(parent, w string, legacyPrefixes ...string) error {
	if !validScope(w) {
		return errors.New("invalid workspace temp scope")
	}
	if parent == "" {
		parent = os.TempDir()
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dir.ReadDir(-1)
	dir.Close()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		for _, prefix := range legacyPrefixes {
			if strings.HasPrefix(entry.Name(), prefix) {
				return errors.New("unattributed historical scratch blocks deletion")
			}
		}
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), tempPrefix(w)) {
			if entry.Type()&os.ModeSymlink != 0 {
				return errors.New("unsafe scratch entry")
			}
			if err = root.RemoveAll(entry.Name()); err != nil {
				return err
			}
		}
	}
	return nil
}

func validScope(w string) bool {
	return workspaceUUID.MatchString(w) || strings.HasPrefix(w, "account:") && workspaceUUID.MatchString(strings.TrimPrefix(w, "account:"))
}
func tempPrefix(w string) string {
	if strings.HasPrefix(w, "account:") {
		return "dictai-account-" + strings.TrimPrefix(w, "account:") + "-"
	}
	return "dictai-ws-" + w + "-"
}
