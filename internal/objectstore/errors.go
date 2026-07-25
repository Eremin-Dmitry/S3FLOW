package objectstore

import (
	"errors"
	"fmt"
	"strings"
)

// ErrorKind is a provider-neutral classification used by retry and user-facing
// error handling.
type ErrorKind string

const (
	ErrorUnknown          ErrorKind = "unknown"
	ErrorNotFound         ErrorKind = "not_found"
	ErrorPermissionDenied ErrorKind = "permission_denied"
	ErrorThrottled        ErrorKind = "throttled"
	ErrorConflict         ErrorKind = "conflict"
	ErrorInvalidRequest   ErrorKind = "invalid_request"
	ErrorTemporary        ErrorKind = "temporary"
	ErrorCancelled        ErrorKind = "cancelled"
)

// BackendError wraps a provider error without leaking provider types into the
// transfer engine.
type BackendError struct {
	Operation string
	Kind      ErrorKind
	Code      string
	Err       error
}

func (e *BackendError) Error() string {
	if e == nil {
		return "<nil>"
	}
	operation := strings.TrimSpace(e.Operation)
	if operation == "" {
		operation = "operation"
	}
	classification := string(e.Kind)
	if strings.TrimSpace(e.Code) != "" {
		classification += "/" + strings.TrimSpace(e.Code)
	}
	if e.Err == nil {
		return fmt.Sprintf("object store %s failed (%s)", operation, classification)
	}
	return fmt.Sprintf("object store %s failed (%s): %v", operation, classification, e.Err)
}

func (e *BackendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Retryable reports whether retry policy may safely retry the failed request.
// Cancellation and caller-invalid requests are deliberately not retryable.
func (e *BackendError) Retryable() bool {
	if e == nil {
		return false
	}
	return e.Kind == ErrorThrottled || e.Kind == ErrorTemporary
}

// ErrorHasKind checks a wrapped error's provider-neutral classification.
func ErrorHasKind(err error, kind ErrorKind) bool {
	var backendErr *BackendError
	return errors.As(err, &backendErr) && backendErr.Kind == kind
}
