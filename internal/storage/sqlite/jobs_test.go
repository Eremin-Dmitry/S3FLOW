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

	var err error
	job, err = store.SaveJob(context.Background(), job, 0)
	if err != nil {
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

	var err error
	job, err = store.SaveJob(context.Background(), job, 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	job, err = store.SaveJob(context.Background(), job, job.Revision)
	if err != nil {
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
	job, err = store.SaveJob(ctx, job, 0)
	if err != nil {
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
		if _, err := store.SaveJob(ctx, job, 0); err != nil {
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

	var err error
	job, err = store.SaveJob(ctx, job, 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	if err := store.DeleteJob(ctx, job.ID); err != nil {
		t.Fatalf("DeleteJob returned error: %v", err)
	}
	_, err = store.FindJobByID(ctx, job.ID)
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestSaveRejectsInvalidJob(t *testing.T) {
	store := newTestStore(t)
	badJob := jobs.Job{ID: "job_bad"}
	if _, err := store.SaveJob(context.Background(), badJob, 0); err == nil {
		t.Fatal("expected invalid job to be rejected")
	}
}

func TestSaveJobRejectsStaleRevision(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)

	job, err := store.SaveJob(ctx, newUploadJob(t, "job_conflict", now), 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	firstWriter := job
	staleWriter := job

	if err := firstWriter.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	firstWriter, err = store.SaveJob(ctx, firstWriter, firstWriter.Revision)
	if err != nil {
		t.Fatalf("first writer SaveJob returned error: %v", err)
	}

	if err := staleWriter.Cancel(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if _, err := store.SaveJob(ctx, staleWriter, staleWriter.Revision); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("expected ErrConflict from stale writer, got %v", err)
	}

	got, err := store.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if got.Revision != firstWriter.Revision || got.Status != jobs.StatusRunning {
		t.Fatalf("stale write changed persisted job: %+v", got)
	}
}

func TestSaveLeasedJobRejectsExpiredLeaseWithoutMutation(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job, err := store.SaveJob(ctx, newUploadJob(t, "job_leased_save", now), 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	lease, err := store.AcquireJobLease(ctx, job.ID, "worker-a", time.Second, now.Add(time.Second))
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}
	if err := job.Start(now.Add(1500 * time.Millisecond)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if _, err := store.SaveLeasedJob(
		ctx,
		lease,
		job,
		job.Revision,
		lease.ExpiresAt,
	); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}
	stored, err := store.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if stored.Status != jobs.StatusPending || stored.Revision != 1 {
		t.Fatalf("expired leased save mutated job: %+v", stored)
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

func TestInitMigratesVersionOneJobsToRevisionedStorage(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "version-one.db"))
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	}()
	if err := store.exec(ctx, createSchemaMigrationsTableSQL); err != nil {
		t.Fatalf("create schema migrations table: %v", err)
	}
	if err := store.applyMigration(ctx, migrations[0]); err != nil {
		t.Fatalf("apply version one migration: %v", err)
	}

	now := time.Date(2026, 7, 16, 12, 0, 0, 123456789, time.UTC)
	job := newUploadJob(t, "job_migrated", now)
	if err := store.exec(
		ctx,
		`INSERT INTO jobs (
			id, direction,
			source_kind, source_path, source_bucket, source_key,
			destination_kind, destination_path, destination_bucket, destination_key,
			status,
			total_bytes, transferred_bytes, completed_parts, failed_parts,
			part_size_bytes, min_concurrency, initial_concurrency, max_concurrency,
			failure_reason, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		string(job.ID),
		string(job.Direction),
		string(job.Source.Kind),
		job.Source.Path,
		job.Source.Bucket,
		job.Source.Key,
		string(job.Destination.Kind),
		job.Destination.Path,
		job.Destination.Bucket,
		job.Destination.Key,
		string(job.Status),
		job.Progress.TotalBytes,
		job.Progress.TransferredBytes,
		job.Progress.CompletedParts,
		job.Progress.FailedParts,
		job.Policy.PartSizeBytes,
		job.Policy.MinConcurrency,
		job.Policy.InitialConcurrency,
		job.Policy.MaxConcurrency,
		job.FailureReason,
		job.CreatedAt.Format(time.RFC3339Nano),
		job.UpdatedAt.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("insert version one job: %v", err)
	}

	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	got, err := store.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	job.Revision = 1
	if !reflect.DeepEqual(got, job) {
		t.Fatalf("migrated job mismatch\nwant: %+v\n got: %+v", job, got)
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
