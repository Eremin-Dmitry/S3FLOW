package jobs

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func newTestUploadJob(t *testing.T) Job {
	t.Helper()
	job, err := NewTransferJob(
		"job_test",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("bucket", "key/source.bin"),
		time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	return job
}

func TestValidLifecycleTransitions(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt

	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if job.Status != StatusRunning {
		t.Fatalf("expected running status, got %q", job.Status)
	}

	if err := job.Pause(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Pause returned error: %v", err)
	}
	if job.Status != StatusPaused {
		t.Fatalf("expected paused status, got %q", job.Status)
	}

	if err := job.Resume(now.Add(3 * time.Second)); err != nil {
		t.Fatalf("Resume returned error: %v", err)
	}
	if job.Status != StatusRunning {
		t.Fatalf("expected running status after resume, got %q", job.Status)
	}

	if err := job.Complete(now.Add(4 * time.Second)); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}
	if job.Status != StatusCompleted {
		t.Fatalf("expected completed status, got %q", job.Status)
	}
}

func TestTerminalJobCannotBeRestarted(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt

	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.Complete(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}

	err := job.Start(now.Add(3 * time.Second))
	if err == nil {
		t.Fatal("expected completed job restart to be rejected")
	}
	if !strings.Contains(err.Error(), "cannot transition") {
		t.Fatalf("expected transition error, got %v", err)
	}
}

func TestFailRequiresReason(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt

	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.Fail(now.Add(2*time.Second), ""); err == nil {
		t.Fatal("expected empty failure reason to be rejected")
	}
}

func TestFailedJobCanEnterRecovery(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt

	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.Fail(now.Add(2*time.Second), "network timeout"); err != nil {
		t.Fatalf("Fail returned error: %v", err)
	}
	if job.FailureReason != "network timeout" {
		t.Fatalf("expected failure reason to be stored, got %q", job.FailureReason)
	}

	if err := job.MarkRecovering(now.Add(3 * time.Second)); err != nil {
		t.Fatalf("MarkRecovering returned error: %v", err)
	}
	if job.Status != StatusRecovering {
		t.Fatalf("expected recovering status, got %q", job.Status)
	}
	if job.FailureReason != "" {
		t.Fatalf("expected failure reason to be cleared, got %q", job.FailureReason)
	}
}

func TestCancellationRequestRequiresCleanupBeforeTerminalState(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.RequestCancel(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("RequestCancel returned error: %v", err)
	}
	if job.Status != StatusCancelling || job.Status.IsTerminal() {
		t.Fatalf("cancellation request became terminal before cleanup: %+v", job)
	}
	if err := job.Cancel(now.Add(3 * time.Second)); err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if job.Status != StatusCancelled || !job.Status.IsTerminal() {
		t.Fatalf("cleanup did not finalize cancellation: %+v", job)
	}
}

func TestApplyProgressRejectsRegression(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt

	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.ApplyProgress(Progress{TotalBytes: 100, TransferredBytes: 50, CompletedParts: 1}, now.Add(2*time.Second)); err != nil {
		t.Fatalf("ApplyProgress returned error: %v", err)
	}
	if err := job.ApplyProgress(Progress{TotalBytes: 100, TransferredBytes: 40, CompletedParts: 1}, now.Add(3*time.Second)); err == nil {
		t.Fatal("expected progress regression to be rejected")
	}
}

func TestApplyProgressRejectsTerminalJob(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt

	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.Complete(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}
	if err := job.ApplyProgress(Progress{TotalBytes: 100, TransferredBytes: 100}, now.Add(3*time.Second)); err == nil {
		t.Fatal("expected terminal progress update to be rejected")
	}
}

func TestTransitionValidationFailureDoesNotMutateJob(t *testing.T) {
	job := newTestUploadJob(t)
	before := job

	if err := job.Start(job.CreatedAt.Add(-time.Second)); err == nil {
		t.Fatal("expected transition with stale timestamp to be rejected")
	}
	if !reflect.DeepEqual(job, before) {
		t.Fatalf("failed transition mutated job\nbefore: %+v\n after: %+v", before, job)
	}
}

func TestCompleteRequiresAllBytesTransferred(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.ApplyProgress(Progress{TotalBytes: 100, TransferredBytes: 50}, now.Add(2*time.Second)); err != nil {
		t.Fatalf("ApplyProgress returned error: %v", err)
	}

	if err := job.Complete(now.Add(3 * time.Second)); err == nil {
		t.Fatal("expected incomplete job completion to be rejected")
	}
	if job.Status != StatusRunning {
		t.Fatalf("failed completion mutated status to %q", job.Status)
	}
}

func TestApplyProgressRejectsTotalSizeChangeWithoutMutation(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.ApplyProgress(Progress{TotalBytes: 100, TransferredBytes: 25}, now.Add(2*time.Second)); err != nil {
		t.Fatalf("ApplyProgress returned error: %v", err)
	}
	before := job

	if err := job.ApplyProgress(Progress{TotalBytes: 200, TransferredBytes: 50}, now.Add(3*time.Second)); err == nil {
		t.Fatal("expected total size change to be rejected")
	}
	if !reflect.DeepEqual(job, before) {
		t.Fatalf("failed progress update mutated job\nbefore: %+v\n after: %+v", before, job)
	}
}

func TestJobUpdatesRejectTimestampsBeforeCurrentState(t *testing.T) {
	job := newTestUploadJob(t)
	now := job.CreatedAt
	if err := job.Start(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	beforeTransition := job
	if err := job.Pause(now.Add(time.Second)); err == nil {
		t.Fatal("expected stale transition time to be rejected")
	}
	if !reflect.DeepEqual(job, beforeTransition) {
		t.Fatalf("stale transition mutated job\nbefore: %+v\n after: %+v", beforeTransition, job)
	}

	if err := job.ApplyProgress(
		Progress{TotalBytes: 100, TransferredBytes: 25},
		now.Add(3*time.Second),
	); err != nil {
		t.Fatalf("ApplyProgress returned error: %v", err)
	}
	beforeProgress := job
	if err := job.ApplyProgress(
		Progress{TotalBytes: 100, TransferredBytes: 50},
		now.Add(2500*time.Millisecond),
	); err == nil {
		t.Fatal("expected stale progress time to be rejected")
	}
	if !reflect.DeepEqual(job, beforeProgress) {
		t.Fatalf("stale progress update mutated job\nbefore: %+v\n after: %+v", beforeProgress, job)
	}
}
