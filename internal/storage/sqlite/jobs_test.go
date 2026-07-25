package sqlite

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

var _ jobs.Repository = (*Store)(nil)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "s3flow.db"))
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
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

func newUploadJob(t *testing.T, id jobs.ID, now time.Time) jobs.Job {
	t.Helper()
	job, err := jobs.NewTransferJob(
		id,
		jobs.DirectionUpload,
		jobs.LocalPath("/tmp/source.bin"),
		jobs.S3Object("bucket", "path/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	return job
}

func TestSaveAndFindJob(t *testing.T) {
	store := newTestStore(t)
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job := newUploadJob(t, "job_save_find", now)
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := job.ApplyProgress(jobs.Progress{TotalBytes: 1000, TransferredBytes: 512, CompletedParts: 8}, now.Add(2*time.Second)); err != nil {
		t.Fatalf("ApplyProgress returned error: %v", err)
	}

	if err := store.SaveJob(context.Background(), job); err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}

	got, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if !reflect.DeepEqual(got, job) {
		t.Fatalf("stored job mismatch\nwant: %+v\n got: %+v", job, got)
	}
}

func TestSaveUpdatesExistingJob(t *testing.T) {
	store := newTestStore(t)
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job := newUploadJob(t, "job_update", now)

	if err := store.SaveJob(context.Background(), job); err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := store.SaveJob(context.Background(), job); err != nil {
		t.Fatalf("second SaveJob returned error: %v", err)
	}

	got, err := store.FindJobByID(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if got.Status != jobs.StatusRunning {
		t.Fatalf("expected updated status running, got %q", got.Status)
	}
}

func TestPersistenceSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state", "s3flow.db")
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job := newUploadJob(t, "job_reopen", now)

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	if err := store.SaveJob(ctx, job); err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen returned error: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	}()
	if err := reopened.Init(ctx); err != nil {
		t.Fatalf("Init after reopen returned error: %v", err)
	}
	got, err := reopened.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("FindJobByID after reopen returned error: %v", err)
	}
	if got.ID != job.ID || got.Status != jobs.StatusPending {
		t.Fatalf("unexpected reopened job: %+v", got)
	}
}

func TestListJobsFiltersByStatusAndLimit(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)

	pending := newUploadJob(t, "job_pending", now)
	running := newUploadJob(t, "job_running", now)
	if err := running.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	failed := newUploadJob(t, "job_failed", now)
	if err := failed.Start(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := failed.Fail(now.Add(3*time.Second), "network timeout"); err != nil {
		t.Fatalf("Fail returned error: %v", err)
	}

	for _, job := range []jobs.Job{pending, running, failed} {
		if err := store.SaveJob(ctx, job); err != nil {
			t.Fatalf("SaveJob(%s) returned error: %v", job.ID, err)
		}
	}

	listed, err := store.ListJobs(ctx, jobs.ListFilter{Statuses: []jobs.Status{jobs.StatusRunning, jobs.StatusFailed}, Limit: 1})
	if err != nil {
		t.Fatalf("ListJobs returned error: %v", err)
	}
	if len(listed) != 1 {
		t.Fatalf("expected one limited job, got %d", len(listed))
	}
	if listed[0].Status != jobs.StatusFailed {
		t.Fatalf("expected most recently updated failed job first, got %+v", listed[0])
	}
}

func TestFindMissingJobReturnsDomainError(t *testing.T) {
	store := newTestStore(t)
	_, err := store.FindJobByID(context.Background(), "job_missing")
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestDeleteJob(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job := newUploadJob(t, "job_delete", now)

	if err := store.SaveJob(ctx, job); err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	if err := store.DeleteJob(ctx, job.ID); err != nil {
		t.Fatalf("DeleteJob returned error: %v", err)
	}
	_, err := store.FindJobByID(ctx, job.ID)
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestSaveRejectsInvalidJob(t *testing.T) {
	store := newTestStore(t)
	badJob := jobs.Job{ID: "job_bad"}
	if err := store.SaveJob(context.Background(), badJob); err == nil {
		t.Fatal("expected invalid job to be rejected")
	}
}

func TestInitRecordsCurrentSchemaVersion(t *testing.T) {
	store := newTestStore(t)

	got, err := store.currentSchemaVersion(context.Background())
	if err != nil {
		t.Fatalf("currentSchemaVersion returned error: %v", err)
	}
	if got != schemaVersion {
		t.Fatalf("expected schema version %d, got %d", schemaVersion, got)
	}
}

func TestMigrationFailureRollsBackAllStatements(t *testing.T) {
	store := newTestStore(t)
	badMigration := migration{
		Version: schemaVersion + 1,
		Statements: []string{
			`CREATE TABLE rollback_probe (id INTEGER PRIMARY KEY);`,
			`THIS IS NOT VALID SQL`,
		},
	}

	if err := store.applyMigration(context.Background(), badMigration); err == nil {
		t.Fatal("expected invalid migration to fail")
	}
	if err := store.exec(context.Background(), `INSERT INTO rollback_probe(id) VALUES(1)`); err == nil {
		t.Fatal("expected migration-created table to be rolled back")
	}
	got, err := store.currentSchemaVersion(context.Background())
	if err != nil {
		t.Fatalf("currentSchemaVersion returned error: %v", err)
	}
	if got != schemaVersion {
		t.Fatalf("failed migration changed schema version to %d", got)
	}
}

func TestSchemaVersionRejectsMigrationGaps(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	if err := store.exec(ctx, `DELETE FROM schema_migrations WHERE version = ?`, schemaVersion); err != nil {
		t.Fatalf("delete schema version: %v", err)
	}
	if err := store.exec(
		ctx,
		`INSERT INTO schema_migrations(version, applied_at) VALUES(?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))`,
		schemaVersion+1,
	); err != nil {
		t.Fatalf("insert gapped schema version: %v", err)
	}

	if _, err := store.currentSchemaVersion(ctx); err == nil {
		t.Fatal("expected gapped migration history to be rejected")
	}
}
