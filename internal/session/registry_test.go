package session

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

func TestRegistryPersistsSessionLifecycle(t *testing.T) {
	ctx := context.Background()
	stateDir := t.TempDir()
	registry, err := NewRegistry(stateDir)
	if err != nil {
		t.Fatalf("NewRegistry returned error: %v", err)
	}
	startedAt := time.Now().UTC().Add(-time.Minute)
	job := sessionTestJob(t, "job_session_lifecycle", startedAt)

	record, err := registry.Prepare(ctx, job.ID, startedAt)
	if err != nil {
		t.Fatalf("Prepare returned error: %v", err)
	}
	if record.State != StateStarting || record.PID != 0 {
		t.Fatalf("unexpected prepared session: %+v", record)
	}
	recordInfo, err := os.Stat(filepath.Join(stateDir, "sessions", string(job.ID)+".json"))
	if err != nil {
		t.Fatalf("stat session record: %v", err)
	}
	if recordInfo.Mode().Perm() != 0o600 {
		t.Fatalf("session record mode = %o, want 600", recordInfo.Mode().Perm())
	}

	record, err = registry.SetPID(ctx, job.ID, 1234, startedAt.Add(time.Second))
	if err != nil {
		t.Fatalf("SetPID returned error: %v", err)
	}
	record, err = registry.MarkRunning(ctx, job, 1234, startedAt.Add(2*time.Second))
	if err != nil {
		t.Fatalf("MarkRunning returned error: %v", err)
	}
	if record.State != StateRunning || record.PID != 1234 {
		t.Fatalf("unexpected running session: %+v", record)
	}

	if err := job.Start(startedAt.Add(3 * time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	job.Progress = jobs.Progress{TotalBytes: 10, TransferredBytes: 5}
	record, err = registry.UpdateJob(ctx, job, startedAt.Add(4*time.Second))
	if err != nil {
		t.Fatalf("UpdateJob returned error: %v", err)
	}
	if record.Progress.TransferredBytes != 5 || record.JobStatus != jobs.StatusRunning {
		t.Fatalf("job snapshot was not persisted: %+v", record)
	}
	telemetry := adaptive.Snapshot{
		TransferID:         string(job.ID),
		Current:            3,
		Min:                1,
		Max:                8,
		SuccessfulTasks:    2,
		TransferredBytes:   5,
		EWMALatency:        time.Second,
		EWMABytesPerSecond: 5,
	}
	record, err = registry.UpdateAdaptive(ctx, job.ID, telemetry, startedAt.Add(5*time.Second))
	if err != nil {
		t.Fatalf("UpdateAdaptive returned error: %v", err)
	}
	if record.Adaptive == nil || *record.Adaptive != telemetry {
		t.Fatalf("adaptive telemetry was not persisted: %+v", record)
	}

	job.Progress = jobs.Progress{TotalBytes: 10, TransferredBytes: 10, CompletedParts: 1}
	if err := job.Complete(startedAt.Add(6 * time.Second)); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}
	record, err = registry.Finish(ctx, job, nil, startedAt.Add(7*time.Second))
	if err != nil {
		t.Fatalf("Finish returned error: %v", err)
	}
	if record.State != StateStopped ||
		record.JobStatus != jobs.StatusCompleted ||
		record.FinishedAt.IsZero() {
		t.Fatalf("unexpected stopped session: %+v", record)
	}

	loaded, err := registry.Read(ctx, job.ID)
	if err != nil {
		t.Fatalf("Read returned error: %v", err)
	}
	if !reflect.DeepEqual(loaded, record) {
		t.Fatalf("loaded record differs:\ngot  %+v\nwant %+v", loaded, record)
	}
	listed, err := registry.List(ctx)
	if err != nil {
		t.Fatalf("List returned error: %v", err)
	}
	if len(listed) != 1 || !reflect.DeepEqual(listed[0], record) {
		t.Fatalf("unexpected sessions: %+v", listed)
	}
}

func TestRegistryRejectsDuplicateActiveSession(t *testing.T) {
	registry, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("NewRegistry returned error: %v", err)
	}
	now := time.Now().UTC()
	jobID := jobs.ID("job_duplicate_session")
	if _, err := registry.Prepare(context.Background(), jobID, now); err != nil {
		t.Fatalf("Prepare returned error: %v", err)
	}
	if _, err := registry.Prepare(context.Background(), jobID, now); err == nil {
		t.Fatal("duplicate active session unexpectedly succeeded")
	}
	if _, err := registry.Read(context.Background(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing session error = %v, want ErrNotFound", err)
	}
}

func TestRegistryCanRetryAfterFailedStart(t *testing.T) {
	registry, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("NewRegistry returned error: %v", err)
	}
	ctx := context.Background()
	now := time.Now().UTC()
	jobID := jobs.ID("job_failed_start")
	if _, err := registry.Prepare(ctx, jobID, now); err != nil {
		t.Fatalf("Prepare returned error: %v", err)
	}
	record, err := registry.FailStart(
		ctx,
		jobID,
		errors.New("injected start failure"),
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("FailStart returned error: %v", err)
	}
	if record.State != StateStopped || record.Error != "injected start failure" {
		t.Fatalf("unexpected failed session: %+v", record)
	}
	if _, err := registry.Prepare(ctx, jobID, now.Add(2*time.Second)); err != nil {
		t.Fatalf("Prepare retry returned error: %v", err)
	}
}

func sessionTestJob(t *testing.T, id jobs.ID, now time.Time) jobs.Job {
	t.Helper()
	job, err := jobs.NewTransferJob(
		id,
		jobs.DirectionUpload,
		jobs.LocalPath("/tmp/source"),
		jobs.S3Object("test-bucket", "object"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	return job
}
