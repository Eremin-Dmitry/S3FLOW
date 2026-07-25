package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

const (
	ExitSuccess     = 0
	ExitFailure     = 1
	ExitUsage       = 2
	ExitNotFound    = 3
	ExitConflict    = 4
	ExitTransfer    = 5
	ExitInterrupted = 130
)

type commandError struct {
	code int
	err  error
}

func (e *commandError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *commandError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func exitError(code int, err error) error {
	if err == nil {
		return nil
	}
	return &commandError{code: code, err: err}
}

func usageError(format string, values ...any) error {
	return exitError(ExitUsage, fmt.Errorf(format, values...))
}

// ExitCode maps application errors to stable process exit codes.
func ExitCode(err error) int {
	if err == nil {
		return ExitSuccess
	}
	var commandErr *commandError
	if errors.As(err, &commandErr) {
		return commandErr.code
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return ExitInterrupted
	case errors.Is(err, jobs.ErrNotFound):
		return ExitNotFound
	case errors.Is(err, jobs.ErrConflict),
		errors.Is(err, jobs.ErrLeaseHeld),
		errors.Is(err, jobs.ErrLeaseLost):
		return ExitConflict
	default:
		return ExitFailure
	}
}
