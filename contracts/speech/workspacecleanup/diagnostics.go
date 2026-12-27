package workspacecleanup

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"syscall"
)

// Only fixed reason labels and Go type names are logged. Error messages may
// contain credentials, object keys, email addresses, paths or query parameters.
func logCleanupFailure(log *slog.Logger, resource string, err error) {
	reasons, types := cleanupFailureFacts(err)
	log.Warn("workspace cleanup pending", "resource", resource, "reasons", reasons, "error_types", types)
}

func cleanupFailureFacts(err error) ([]string, []string) {
	reasons, types := map[string]bool{}, map[string]bool{}
	remaining := 32
	var visit func(error)
	visit = func(e error) {
		if e == nil || remaining == 0 {
			return
		}
		remaining--
		// Step returns joined failures; inspect leaves without formatting the join.
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, child := range joined.Unwrap() {
				visit(child)
			}
			return
		}
		if wrapped := errors.Unwrap(e); wrapped != nil {
			visit(wrapped)
			return
		}
		types[fmt.Sprintf("%T", e)] = true
		switch {
		case errors.Is(e, context.DeadlineExceeded):
			reasons["timeout"] = true
		case errors.Is(e, context.Canceled):
			reasons["cancelled"] = true
		case errors.Is(e, fs.ErrPermission):
			reasons["permission_denied"] = true
		case errors.Is(e, fs.ErrNotExist):
			reasons["path_missing"] = true
		case errors.Is(e, syscall.EROFS):
			reasons["read_only_filesystem"] = true
		case errors.Is(e, syscall.EWOULDBLOCK):
			reasons["lock_busy"] = true
		default:
			// These messages are constants in our cleanup implementation. Unknown
			// strings are deliberately collapsed, never copied into logs.
			known := map[string]string{
				"workspace IO still active":                             "workspace_busy",
				"upload form still active":                              "upload_busy",
				"object references still changing":                      "references_busy",
				"workspace inventory unavailable":                       "inventory_unavailable",
				"object ownership conflict":                             "ownership_conflict",
				"unattributed anonymous object blocks account deletion": "anonymous_object_unattributed",
				"workspace objects remain":                              "objects_remain",
				"invalid workspace temp scope":                          "invalid_temp_scope",
				"unattributed historical scratch blocks deletion":       "legacy_scratch_unattributed",
				"unsafe scratch entry":                                  "unsafe_scratch_entry",
				"dedicated absolute AUDIO_UPLOAD_SCRATCH_DIR required":  "scratch_config_invalid",
				"unknown entry in upload scratch root":                  "scratch_root_unattributed",
				"unsafe upload scratch scope":                           "scratch_scope_unsafe",
				"unattributed legacy upload tempfile blocks deletion":   "legacy_upload_unattributed",
				"unattributed upload scratch entry":                     "scratch_entry_unattributed",
				"unattributed file in upload scratch request":           "scratch_file_unattributed",
			}
			reason := known[e.Error()]
			if reason == "" {
				reason = "unclassified"
			}
			reasons[reason] = true
		}
	}
	visit(err)
	ordered := func(values map[string]bool) []string {
		out := make([]string, 0, len(values))
		for value := range values {
			out = append(out, value)
		}
		sort.Strings(out)
		return out
	}
	return ordered(reasons), ordered(types)
}
