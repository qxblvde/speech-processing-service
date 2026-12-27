package workspacecleanup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"reflect"
	"strings"
	"syscall"
	"testing"
)

func TestCleanupFailureLogsSafeFactsFromJoinedErrors(t *testing.T) {
	const private = "secret-password user@example.test private/object/path"
	err := errors.Join(
		fmt.Errorf("private endpoint %s: %w", private, context.DeadlineExceeded),
		&fs.PathError{Op: "remove", Path: private, Err: syscall.EROFS},
		errors.New("object ownership conflict"),
		errors.New(private),
	)
	var output bytes.Buffer
	logCleanupFailure(slog.New(slog.NewJSONHandler(&output, nil)), "audio", err)
	for _, value := range []string{"timeout", "read_only_filesystem", "ownership_conflict", "unclassified"} {
		if !strings.Contains(output.String(), value) {
			t.Errorf("missing safe reason %s", value)
		}
	}
	for _, value := range strings.Fields(private) {
		if strings.Contains(output.String(), value) {
			t.Error("private error data leaked")
		}
	}
}

func TestCleanupFailureFactsClassifiesStorageGuards(t *testing.T) {
	for message, want := range map[string]string{
		"unattributed anonymous object blocks account deletion": "anonymous_object_unattributed",
		"invalid workspace temp scope":                          "invalid_temp_scope",
		"unattributed historical scratch blocks deletion":       "legacy_scratch_unattributed",
		"unknown entry in upload scratch root":                  "scratch_root_unattributed",
		"unattributed file in upload scratch request":           "scratch_file_unattributed",
	} {
		t.Run(want, func(t *testing.T) {
			reasons, _ := cleanupFailureFacts(errors.New(message))
			if !reflect.DeepEqual(reasons, []string{want}) {
				t.Fatalf("got %v, want %s", reasons, want)
			}
		})
	}
}

type cyclicCleanupError struct{}

func (*cyclicCleanupError) Error() string   { return "cycle" }
func (e *cyclicCleanupError) Unwrap() error { return e }

func TestCleanupFailureFactsBoundsTraversal(t *testing.T) {
	reasons, types := cleanupFailureFacts(&cyclicCleanupError{})
	if len(reasons) != 0 || len(types) != 0 {
		t.Fatal("cyclic wrappers should be bounded without logging their messages")
	}
}
