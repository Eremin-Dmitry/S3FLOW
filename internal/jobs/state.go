package jobs

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// CanTransition reports whether a job may move from one status to another.
func CanTransition(from Status, to Status) bool {
	if from == to {
		return true
	}

	allowed := map[Status]map[Status]bool{
		StatusPending: {
			StatusRunning:    true,
			StatusPaused:     true,
			StatusFailed:     true,
			StatusCancelling: true,
			StatusCancelled:  true,
		},
		StatusRunning: {
			StatusPaused:     true,
			StatusCompleted:  true,
			StatusFailed:     true,
			StatusCancelling: true,
			StatusCancelled:  true,
			StatusRecovering: true,
		},
		StatusPaused: {
			StatusRunning:    true,
			StatusFailed:     true,
			StatusCancelling: true,
			StatusCancelled:  true,
		},
		StatusRecovering: {
			StatusRunning:    true,
			StatusPaused:     true,
			StatusFailed:     true,
			StatusCancelling: true,
			StatusCancelled:  true,
		},
		StatusFailed: {
			StatusRecovering: true,
			StatusCancelling: true,
			StatusCancelled:  true,
		},
		StatusCancelling: {
			StatusCancelled: true,
		},
		StatusCompleted: {},
		StatusCancelled: {},
	}

	return allowed[from][to]
}

// TransitionTo applies a validated lifecycle transition.
func (j *Job) TransitionTo(next Status, now time.Time, reason string) error {
	if j == nil {
		return errors.New("job is nil")
	}
	if err := next.Validate(); err != nil {
		return err
	}
	if now.IsZero() {
		return errors.New("transition time cannot be zero")
	}
	if now.UTC().Before(j.UpdatedAt) {
		return errors.New("transition time cannot move backwards")
	}
	if !CanTransition(j.Status, next) {
		return fmt.Errorf("cannot transition job %s from %s to %s", j.ID, j.Status, next)
	}

	if next == StatusFailed && strings.TrimSpace(reason) == "" {
		return errors.New("failure reason is required when transitioning to failed")
	}

	candidate := *j
	if next != StatusFailed && next != j.Status {
		candidate.FailureReason = ""
	}
	if next == StatusFailed {
		candidate.FailureReason = strings.TrimSpace(reason)
	}

	candidate.Status = next
	candidate.UpdatedAt = now.UTC()
	if err := candidate.Validate(); err != nil {
		return err
	}
	*j = candidate
	return nil
}

func (j *Job) Start(now time.Time) error {
	return j.TransitionTo(StatusRunning, now, "")
}

func (j *Job) Pause(now time.Time) error {
	return j.TransitionTo(StatusPaused, now, "")
}

func (j *Job) Resume(now time.Time) error {
	return j.TransitionTo(StatusRunning, now, "")
}

func (j *Job) Complete(now time.Time) error {
	return j.TransitionTo(StatusCompleted, now, "")
}

func (j *Job) Fail(now time.Time, reason string) error {
	return j.TransitionTo(StatusFailed, now, reason)
}

func (j *Job) Cancel(now time.Time) error {
	return j.TransitionTo(StatusCancelled, now, "")
}

func (j *Job) RequestCancel(now time.Time) error {
	return j.TransitionTo(StatusCancelling, now, "")
}

func (j *Job) MarkRecovering(now time.Time) error {
	return j.TransitionTo(StatusRecovering, now, "")
}

// ApplyProgress updates durable progress without allowing regressions or impossible values.
func (j *Job) ApplyProgress(progress Progress, now time.Time) error {
	if j == nil {
		return errors.New("job is nil")
	}
	if now.IsZero() {
		return errors.New("progress update time cannot be zero")
	}
	if now.UTC().Before(j.UpdatedAt) {
		return errors.New("progress update time cannot move backwards")
	}
	if j.Status.IsTerminal() {
		return fmt.Errorf("cannot update progress for terminal job %s", j.ID)
	}
	if err := progress.Validate(); err != nil {
		return err
	}
	if progress.TransferredBytes < j.Progress.TransferredBytes {
		return errors.New("transferred bytes cannot move backwards")
	}
	if progress.CompletedParts < j.Progress.CompletedParts {
		return errors.New("completed parts cannot move backwards")
	}
	if j.Progress.TotalBytes > 0 && progress.TotalBytes != j.Progress.TotalBytes {
		return errors.New("total bytes cannot change after being established")
	}

	candidate := *j
	candidate.Progress = progress
	candidate.UpdatedAt = now.UTC()
	if err := candidate.Validate(); err != nil {
		return err
	}
	*j = candidate
	return nil
}
