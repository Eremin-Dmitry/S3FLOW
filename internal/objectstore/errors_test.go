package objectstore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestBackendErrorSupportsClassificationAndUnwrap(t *testing.T) {
	err := &BackendError{
		Operation: "get object",
		Kind:      ErrorTemporary,
		Code:      "InternalError",
		Err:       context.DeadlineExceeded,
	}

	if !ErrorHasKind(err, ErrorTemporary) {
		t.Fatal("expected temporary classification")
	}
	if !err.Retryable() {
		t.Fatal("expected temporary backend error to be retryable")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expected wrapped cause to be discoverable")
	}
	if !strings.Contains(err.Error(), "InternalError") {
		t.Fatalf("expected provider code in error, got %q", err.Error())
	}
}

func TestCancelledBackendErrorIsNotRetryable(t *testing.T) {
	err := &BackendError{Kind: ErrorCancelled, Err: context.Canceled}
	if err.Retryable() {
		t.Fatal("expected cancelled error not to be retryable")
	}
}
