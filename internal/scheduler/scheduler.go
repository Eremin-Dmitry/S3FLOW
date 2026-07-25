package scheduler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

var (
	ErrPaused    = errors.New("transfer paused")
	ErrCancelled = errors.New("transfer cancelled")
)

var errExecutionFinished = errors.New("transfer execution finished")

// Executor is implemented by a direction-specific transfer engine.
type Executor interface {
	Execute(ctx context.Context, lease jobs.JobLease) error
	Cancel(ctx context.Context, lease jobs.JobLease) error
}

type Options struct {
	Owner          string
	LeaseTTL       time.Duration
	RenewInterval  time.Duration
	PollInterval   time.Duration
	CleanupTimeout time.Duration
	Now            func() time.Time
	OnProgress     func(jobs.Job)
}

func DefaultOptions() Options {
	return Options{
		Owner:          defaultOwner(),
		LeaseTTL:       30 * time.Second,
		RenewInterval:  10 * time.Second,
		PollInterval:   250 * time.Millisecond,
		CleanupTimeout: 30 * time.Second,
		Now:            time.Now,
	}
}

func (o Options) normalized() (Options, error) {
	defaults := DefaultOptions()
	if strings.TrimSpace(o.Owner) == "" {
		o.Owner = defaults.Owner
	}
	if strings.TrimSpace(o.Owner) != o.Owner {
		return Options{}, errors.New("scheduler owner cannot contain surrounding whitespace")
	}
	if o.LeaseTTL == 0 {
		o.LeaseTTL = defaults.LeaseTTL
	}
	if o.RenewInterval == 0 {
		o.RenewInterval = defaults.RenewInterval
	}
	if o.PollInterval == 0 {
		o.PollInterval = defaults.PollInterval
	}
	if o.CleanupTimeout == 0 {
		o.CleanupTimeout = defaults.CleanupTimeout
	}
	if o.LeaseTTL <= 0 {
		return Options{}, errors.New("scheduler lease TTL must be positive")
	}
	if o.RenewInterval <= 0 || o.RenewInterval >= o.LeaseTTL {
		return Options{}, errors.New("scheduler renewal interval must be positive and below lease TTL")
	}
	if o.PollInterval <= 0 {
		return Options{}, errors.New("scheduler poll interval must be positive")
	}
	if o.CleanupTimeout <= 0 {
		return Options{}, errors.New("scheduler cleanup timeout must be positive")
	}
	if o.Now == nil {
		o.Now = defaults.Now
	}
	return o, nil
}

type Scheduler struct {
	repository jobs.Repository
	executors  map[jobs.Direction]Executor
	options    Options
}

func New(
	repository jobs.Repository,
	executors map[jobs.Direction]Executor,
	options Options,
) (*Scheduler, error) {
	if nilInterface(repository) {
		return nil, errors.New("scheduler repository is nil")
	}
	normalized, err := options.normalized()
	if err != nil {
		return nil, err
	}
	required := []jobs.Direction{jobs.DirectionUpload, jobs.DirectionDownload}
	copied := make(map[jobs.Direction]Executor, len(required))
	for _, direction := range required {
		executor := executors[direction]
		if nilInterface(executor) {
			return nil, fmt.Errorf("scheduler executor for %s is nil", direction)
		}
		copied[direction] = executor
	}
	return &Scheduler{
		repository: repository,
		executors:  copied,
		options:    normalized,
	}, nil
}

// Run acquires a fenced lease and executes or cleans up one durable job.
func (s *Scheduler) Run(ctx context.Context, jobID jobs.ID) error {
	if ctx == nil {
		return errors.New("scheduler context is nil")
	}
	if strings.TrimSpace(string(jobID)) == "" {
		return errors.New("scheduler job id cannot be empty")
	}
	initial, err := s.repository.FindJobByID(ctx, jobID)
	if err != nil {
		return err
	}
	switch initial.Status {
	case jobs.StatusCompleted:
		s.report(initial)
		return nil
	case jobs.StatusCancelled:
		s.report(initial)
		return ErrCancelled
	}
	executor, ok := s.executors[initial.Direction]
	if !ok {
		return fmt.Errorf("scheduler has no executor for %s", initial.Direction)
	}
	lease, err := s.repository.AcquireJobLease(
		ctx,
		jobID,
		s.options.Owner,
		s.options.LeaseTTL,
		s.now(),
	)
	if err != nil {
		return err
	}

	runErr := s.runLeased(ctx, initial, lease, executor)
	releaseErr := s.releaseLease(lease)
	if errors.Is(releaseErr, jobs.ErrLeaseLost) {
		releaseErr = nil
	}
	return errors.Join(runErr, releaseErr)
}

func (s *Scheduler) runLeased(
	ctx context.Context,
	initial jobs.Job,
	lease jobs.JobLease,
	executor Executor,
) error {
	current, err := s.repository.FindJobByID(ctx, initial.ID)
	if err != nil {
		return err
	}
	switch current.Status {
	case jobs.StatusCompleted:
		return nil
	case jobs.StatusCancelled:
		return ErrCancelled
	case jobs.StatusCancelling:
		return s.cancelLeased(ctx, lease, executor)
	case jobs.StatusPaused:
		if initial.Status != jobs.StatusPaused {
			return ErrPaused
		}
	}
	if current.Status == jobs.StatusRunning {
		now := operationTime(s.now(), current.UpdatedAt)
		if err := current.MarkRecovering(now); err != nil {
			return err
		}
		current, err = s.repository.SaveLeasedJob(
			ctx,
			lease,
			current,
			current.Revision,
			now,
		)
		if err != nil {
			return err
		}
	}
	s.report(current)

	runCtx, cancelRun := context.WithCancelCause(ctx)
	monitorDone := make(chan error, 1)
	go func() {
		monitorDone <- s.monitor(runCtx, cancelRun, lease)
	}()

	executeErr := executor.Execute(runCtx, lease)
	cancelRun(errExecutionFinished)
	monitorErr := <-monitorDone
	if errors.Is(monitorErr, errExecutionFinished) ||
		errors.Is(monitorErr, ErrPaused) ||
		errors.Is(monitorErr, ErrCancelled) {
		monitorErr = nil
	}

	latest, findErr := s.repository.FindJobByID(context.WithoutCancel(ctx), initial.ID)
	if findErr != nil {
		return errors.Join(executeErr, monitorErr, findErr)
	}
	s.report(latest)
	switch latest.Status {
	case jobs.StatusCompleted:
		return nil
	case jobs.StatusCancelling:
		return errors.Join(s.cancelLeased(ctx, lease, executor), monitorErr)
	case jobs.StatusCancelled:
		return ErrCancelled
	case jobs.StatusPaused:
		return ErrPaused
	}
	if ctx.Err() != nil {
		pauseErr := s.pauseInterrupted(ctx, lease)
		return errors.Join(ctx.Err(), pauseErr)
	}
	if monitorErr != nil {
		return errors.Join(executeErr, monitorErr)
	}
	if executeErr == nil {
		return fmt.Errorf(
			"executor returned while job %s remained in status %s",
			latest.ID,
			latest.Status,
		)
	}
	return executeErr
}

func (s *Scheduler) monitor(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	lease jobs.JobLease,
) error {
	renewTicker := time.NewTicker(s.options.RenewInterval)
	defer renewTicker.Stop()
	pollTicker := time.NewTicker(s.options.PollInterval)
	defer pollTicker.Stop()
	currentLease := lease
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-renewTicker.C:
			renewed, err := s.repository.RenewJobLease(
				ctx,
				currentLease,
				s.options.LeaseTTL,
				s.now(),
			)
			if err != nil {
				cancel(err)
				return err
			}
			currentLease = renewed
		case <-pollTicker.C:
			job, err := s.repository.FindJobByID(ctx, lease.JobID)
			if err != nil {
				cancel(err)
				return err
			}
			s.report(job)
			switch job.Status {
			case jobs.StatusPaused:
				cancel(ErrPaused)
				return ErrPaused
			case jobs.StatusCancelling, jobs.StatusCancelled:
				cancel(ErrCancelled)
				return ErrCancelled
			}
		}
	}
}

func (s *Scheduler) cancelLeased(
	ctx context.Context,
	lease jobs.JobLease,
	executor Executor,
) error {
	cleanupCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		s.options.CleanupTimeout,
	)
	defer cancel()
	if err := executor.Cancel(cleanupCtx, lease); err != nil {
		return err
	}
	job, err := s.repository.FindJobByID(cleanupCtx, lease.JobID)
	if err != nil {
		return err
	}
	s.report(job)
	return ErrCancelled
}

func (s *Scheduler) pauseInterrupted(ctx context.Context, lease jobs.JobLease) error {
	cleanupCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		s.options.CleanupTimeout,
	)
	defer cancel()
	job, err := s.repository.FindJobByID(cleanupCtx, lease.JobID)
	if err != nil {
		return err
	}
	switch job.Status {
	case jobs.StatusPending, jobs.StatusRunning, jobs.StatusRecovering:
		now := operationTime(s.now(), job.UpdatedAt)
		if err := job.Pause(now); err != nil {
			return err
		}
		job, err = s.repository.SaveLeasedJob(
			cleanupCtx,
			lease,
			job,
			job.Revision,
			now,
		)
		if err != nil {
			return err
		}
		s.report(job)
	}
	return nil
}

func (s *Scheduler) releaseLease(lease jobs.JobLease) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.options.CleanupTimeout)
	defer cancel()
	return s.repository.ReleaseJobLease(ctx, lease)
}

// Recover runs abandoned executing jobs and unfinished cancellation cleanup.
func (s *Scheduler) Recover(ctx context.Context, limit int) error {
	if ctx == nil {
		return errors.New("scheduler recovery context is nil")
	}
	recoverable, err := s.repository.ListRecoverableJobs(ctx, s.now(), limit)
	if err != nil {
		return err
	}
	var result error
	for _, job := range recoverable {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err)
		}
		runErr := s.Run(ctx, job.ID)
		if errors.Is(runErr, ErrCancelled) {
			runErr = nil
		}
		if runErr != nil {
			result = errors.Join(result, fmt.Errorf("recover job %s: %w", job.ID, runErr))
		}
	}
	return result
}

func (s *Scheduler) report(job jobs.Job) {
	if s.options.OnProgress != nil {
		s.options.OnProgress(job)
	}
}

func (s *Scheduler) now() time.Time {
	return s.options.Now().UTC()
}

func operationTime(now time.Time, updatedAt time.Time) time.Time {
	if now.Before(updatedAt) {
		return updatedAt
	}
	return now
}

func defaultOwner() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "localhost"
	}
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
