package scheduler

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
)

type fakeExecutor struct {
	execute func(context.Context, jobs.JobLease) error
	cancel  func(context.Context, jobs.JobLease) error
}

func (e *fakeExecutor) Execute(ctx context.Context, lease jobs.JobLease) error {
	return e.execute(ctx, lease)
}

func (e *fakeExecutor) Cancel(ctx context.Context, lease jobs.JobLease) error {
	return e.cancel(ctx, lease)
}

func newSchedulerStore(t *testing.T) *sqlite.Store {
	t.Helper()
	store, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	})
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	return store
}

func saveSchedulerJob(t *testing.T, store *sqlite.Store, id jobs.ID) jobs.Job {
	t.Helper()
	now := time.Now().UTC().Add(-time.Minute)
	job, err := jobs.NewTransferJob(
		id,
		jobs.DirectionUpload,
		jobs.LocalPath("/tmp/source.bin"),
		jobs.S3Object("my-bucket", "path/file.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job, err = store.SaveJob(context.Background(), job, 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	return job
}

func schedulerTestOptions() Options {
	return Options{
		Owner:          "test-worker",
		LeaseTTL:       120 * time.Millisecond,
		RenewInterval:  30 * time.Millisecond,
		PollInterval:   5 * time.Millisecond,
		CleanupTimeout: time.Second,
	}
}

func newTestScheduler(
	t *testing.T,
	store *sqlite.Store,
	executor Executor,
) *Scheduler {
	t.Helper()
	value, err := New(
		store,
		map[jobs.Direction]Executor{
			jobs.DirectionUpload:   executor,
			jobs.DirectionDownload: executor,
		},
		schedulerTestOptions(),
	)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	return value
}

func TestRunRenewsLeaseUntilExecutorCompletes(t *testing.T) {
	store := newSchedulerStore(t)
	job := saveSchedulerJob(t, store, "job_scheduler_renew")
	executor := &fakeExecutor{}
	executor.execute = func(ctx context.Context, lease jobs.JobLease) error {
		current, err := store.FindJobByID(ctx, lease.JobID)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if err := current.Start(now); err != nil {
			return err
		}
		current, err = store.SaveLeasedJob(ctx, lease, current, current.Revision, now)
		if err != nil {
			return err
		}
		timer := time.NewTimer(220 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		now = time.Now().UTC()
		if err := store.CheckJobLease(ctx, lease, now); err != nil {
			return err
		}
		if err := current.Complete(now); err != nil {
			return err
		}
		_, err = store.SaveLeasedJob(ctx, lease, current, current.Revision, now)
		return err
	}
	executor.cancel = func(context.Context, jobs.JobLease) error {
		return errors.New("unexpected cancellation")
	}
	scheduler := newTestScheduler(t, store, executor)

	if err := scheduler.Run(context.Background(), job.ID); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	stored, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if stored.Status != jobs.StatusCompleted {
		t.Fatalf("executor did not complete job: %+v", stored)
	}
}

func TestExternalCancellationStopsWorkerAndRunsCleanup(t *testing.T) {
	store := newSchedulerStore(t)
	job := saveSchedulerJob(t, store, "job_scheduler_cancel")
	started := make(chan struct{})
	var once sync.Once
	cancelCalls := 0
	executor := &fakeExecutor{}
	executor.execute = func(ctx context.Context, lease jobs.JobLease) error {
		current, err := store.FindJobByID(ctx, lease.JobID)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if err := current.Start(now); err != nil {
			return err
		}
		if _, err := store.SaveLeasedJob(ctx, lease, current, current.Revision, now); err != nil {
			return err
		}
		once.Do(func() { close(started) })
		<-ctx.Done()
		return ctx.Err()
	}
	executor.cancel = func(ctx context.Context, lease jobs.JobLease) error {
		cancelCalls++
		current, err := store.FindJobByID(ctx, lease.JobID)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if err := current.Cancel(now); err != nil {
			return err
		}
		_, err = store.SaveLeasedJob(ctx, lease, current, current.Revision, now)
		return err
	}
	scheduler := newTestScheduler(t, store, executor)
	result := make(chan error, 1)
	go func() {
		result <- scheduler.Run(context.Background(), job.ID)
	}()
	<-started

	current, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	now := time.Now().UTC()
	if err := current.RequestCancel(now); err != nil {
		t.Fatalf("RequestCancel returned error: %v", err)
	}
	if _, err := store.SaveJob(context.Background(), current, current.Revision); err != nil {
		t.Fatalf("SaveJob cancellation request returned error: %v", err)
	}
	if err := <-result; !errors.Is(err, ErrCancelled) {
		t.Fatalf("expected ErrCancelled, got %v", err)
	}
	stored, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID after cancellation returned error: %v", err)
	}
	if stored.Status != jobs.StatusCancelled || cancelCalls != 1 {
		t.Fatalf("unexpected cancellation result: job=%+v calls=%d", stored, cancelCalls)
	}
}

func TestContextInterruptionLeavesJobPaused(t *testing.T) {
	store := newSchedulerStore(t)
	job := saveSchedulerJob(t, store, "job_scheduler_interrupt")
	started := make(chan struct{})
	executor := &fakeExecutor{}
	executor.execute = func(ctx context.Context, lease jobs.JobLease) error {
		current, err := store.FindJobByID(ctx, lease.JobID)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if err := current.Start(now); err != nil {
			return err
		}
		if _, err := store.SaveLeasedJob(ctx, lease, current, current.Revision, now); err != nil {
			return err
		}
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	executor.cancel = func(context.Context, jobs.JobLease) error {
		return errors.New("unexpected cancellation")
	}
	scheduler := newTestScheduler(t, store, executor)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- scheduler.Run(ctx, job.ID)
	}()
	<-started
	cancel()

	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	stored, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if stored.Status != jobs.StatusPaused {
		t.Fatalf("interrupted job was not paused: %+v", stored)
	}
}

func TestRunMarksAbandonedRunningJobRecoveringBeforeExecution(t *testing.T) {
	store := newSchedulerStore(t)
	job := saveSchedulerJob(t, store, "job_scheduler_recover")
	now := time.Now().UTC().Add(-time.Second)
	if err := job.Start(now); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	var err error
	job, err = store.SaveJob(context.Background(), job, job.Revision)
	if err != nil {
		t.Fatalf("SaveJob running returned error: %v", err)
	}
	observed := jobs.Status("")
	executor := &fakeExecutor{}
	executor.execute = func(ctx context.Context, lease jobs.JobLease) error {
		current, err := store.FindJobByID(ctx, lease.JobID)
		if err != nil {
			return err
		}
		observed = current.Status
		now := time.Now().UTC()
		if err := current.Start(now); err != nil {
			return err
		}
		current, err = store.SaveLeasedJob(ctx, lease, current, current.Revision, now)
		if err != nil {
			return err
		}
		now = time.Now().UTC()
		if err := current.Complete(now); err != nil {
			return err
		}
		_, err = store.SaveLeasedJob(ctx, lease, current, current.Revision, now)
		return err
	}
	executor.cancel = func(context.Context, jobs.JobLease) error {
		return errors.New("unexpected cancellation")
	}
	scheduler := newTestScheduler(t, store, executor)

	if err := scheduler.Run(context.Background(), job.ID); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if observed != jobs.StatusRecovering {
		t.Fatalf("executor observed status %s instead of recovering", observed)
	}
}

func TestRecoverFinishesAbandonedCancellation(t *testing.T) {
	store := newSchedulerStore(t)
	job := saveSchedulerJob(t, store, "job_scheduler_recover_cancel")
	now := time.Now().UTC()
	if err := job.RequestCancel(now); err != nil {
		t.Fatalf("RequestCancel returned error: %v", err)
	}
	var err error
	job, err = store.SaveJob(context.Background(), job, job.Revision)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	executor := &fakeExecutor{}
	executor.execute = func(context.Context, jobs.JobLease) error {
		return errors.New("unexpected execution")
	}
	executor.cancel = func(ctx context.Context, lease jobs.JobLease) error {
		current, err := store.FindJobByID(ctx, lease.JobID)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if err := current.Cancel(now); err != nil {
			return err
		}
		_, err = store.SaveLeasedJob(ctx, lease, current, current.Revision, now)
		return err
	}
	scheduler := newTestScheduler(t, store, executor)

	if err := scheduler.Recover(context.Background(), 0); err != nil {
		t.Fatalf("Recover returned error: %v", err)
	}
	stored, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if stored.Status != jobs.StatusCancelled {
		t.Fatalf("recovery did not finish cancellation: %+v", stored)
	}
}
