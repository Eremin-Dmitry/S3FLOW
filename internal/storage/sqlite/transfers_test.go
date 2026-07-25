package sqlite

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

type transferFixture struct {
	Job           jobs.Job
	Plan          jobs.TransferPlan
	Parts         []jobs.TransferPart
	OriginalPlan  jobs.TransferPlan
	OriginalParts []jobs.TransferPart
}

func createUploadTransfer(
	t *testing.T,
	store *Store,
	id jobs.ID,
	now time.Time,
	totalBytes int64,
	partSizeBytes int64,
) transferFixture {
	t.Helper()
	ctx := context.Background()
	job := newUploadJob(t, id, now)
	job.Policy.PartSizeBytes = partSizeBytes

	var err error
	job, err = store.SaveJob(ctx, job, 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	source := jobs.LocalFileIdentity(job.Source, totalBytes, now.Add(-time.Hour))
	destination := jobs.MissingEndpoint(job.Destination)
	originalPlan, originalParts, err := jobs.NewTransferPlan(
		job,
		source,
		destination,
		"",
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	plan, job, err := store.CreateTransferPlan(ctx, originalPlan, originalParts, job.Revision)
	if err != nil {
		t.Fatalf("CreateTransferPlan returned error: %v", err)
	}
	parts, err := store.ListTransferParts(ctx, job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	return transferFixture{
		Job:           job,
		Plan:          plan,
		Parts:         parts,
		OriginalPlan:  originalPlan,
		OriginalParts: originalParts,
	}
}

func TestCreateTransferPlanPersistsIdentityLayoutAndProgress(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	fixture := createUploadTransfer(t, store, "job_plan", now, 10, 4)

	if fixture.Plan.Revision != 1 {
		t.Fatalf("expected plan revision 1, got %d", fixture.Plan.Revision)
	}
	if fixture.Job.Revision != 2 {
		t.Fatalf("expected job revision 2 after planning, got %d", fixture.Job.Revision)
	}
	if fixture.Job.Progress != (jobs.Progress{TotalBytes: 10}) {
		t.Fatalf("unexpected planned job progress: %+v", fixture.Job.Progress)
	}
	if len(fixture.Parts) != 3 {
		t.Fatalf("expected three parts, got %d", len(fixture.Parts))
	}
	wantSizes := []int64{4, 4, 2}
	for index, part := range fixture.Parts {
		if part.Revision != 1 || part.Number != index+1 || part.SizeBytes != wantSizes[index] {
			t.Fatalf("unexpected persisted part %d: %+v", index+1, part)
		}
	}

	gotPlan, err := store.FindTransferPlan(ctx, fixture.Job.ID)
	if err != nil {
		t.Fatalf("FindTransferPlan returned error: %v", err)
	}
	if !reflect.DeepEqual(gotPlan, fixture.Plan) {
		t.Fatalf("stored plan mismatch\nwant: %+v\n got: %+v", fixture.Plan, gotPlan)
	}
	gotJob, err := store.FindJobByID(ctx, fixture.Job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if !reflect.DeepEqual(gotJob, fixture.Job) {
		t.Fatalf("stored job mismatch\nwant: %+v\n got: %+v", fixture.Job, gotJob)
	}

	_, _, err = store.CreateTransferPlan(
		ctx,
		fixture.OriginalPlan,
		fixture.OriginalParts,
		fixture.Job.Revision,
	)
	if !errors.Is(err, jobs.ErrPlanExists) {
		t.Fatalf("expected ErrPlanExists, got %v", err)
	}
}

func TestTransferPlanUpdateRequiresLeaseAndRevision(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	fixture := createUploadTransfer(t, store, "job_plan_update", now, 10, 4)
	lease, err := store.AcquireJobLease(ctx, fixture.Job.ID, "worker-a", time.Minute, now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}

	stale := fixture.Plan
	update := fixture.Plan
	update.MultipartUploadID = "upload-123"
	update.UpdatedAt = now.Add(3 * time.Second)
	update, err = store.UpdateTransferPlan(ctx, lease, update, update.Revision, now.Add(3*time.Second))
	if err != nil {
		t.Fatalf("UpdateTransferPlan returned error: %v", err)
	}
	if update.Revision != 2 || update.MultipartUploadID != "upload-123" {
		t.Fatalf("unexpected updated plan: %+v", update)
	}

	stale.MultipartUploadID = "stale-upload"
	stale.UpdatedAt = now.Add(4 * time.Second)
	if _, err := store.UpdateTransferPlan(
		ctx,
		lease,
		stale,
		stale.Revision,
		now.Add(4*time.Second),
	); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("expected ErrConflict for stale plan, got %v", err)
	}
	got, err := store.FindTransferPlan(ctx, fixture.Job.ID)
	if err != nil {
		t.Fatalf("FindTransferPlan returned error: %v", err)
	}
	if !reflect.DeepEqual(got, update) {
		t.Fatalf("stale update changed stored plan\nwant: %+v\n got: %+v", update, got)
	}
}

func TestJobLeaseFencesWorkersAndSupportsTakeover(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	job, err := store.SaveJob(ctx, newUploadJob(t, "job_lease", now), 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}

	first, err := store.AcquireJobLease(ctx, job.ID, "worker-a", 10*time.Second, now.Add(time.Second))
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}
	if _, err := store.AcquireJobLease(ctx, job.ID, "worker-b", time.Minute, now.Add(2*time.Second)); !errors.Is(err, jobs.ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}
	if _, err := store.RenewJobLease(ctx, first, 5*time.Second, now.Add(3*time.Second)); err == nil {
		t.Fatal("expected lease renewal that shortens expiration to be rejected")
	}
	renewed, err := store.RenewJobLease(ctx, first, 20*time.Second, now.Add(3*time.Second))
	if err != nil {
		t.Fatalf("RenewJobLease returned error: %v", err)
	}
	if !renewed.ExpiresAt.Equal(now.Add(23 * time.Second)) {
		t.Fatalf("unexpected renewed expiration: %s", renewed.ExpiresAt)
	}

	takeover, err := store.AcquireJobLease(ctx, job.ID, "worker-b", time.Minute, renewed.ExpiresAt)
	if err != nil {
		t.Fatalf("AcquireJobLease after expiry returned error: %v", err)
	}
	if takeover.Token == first.Token {
		t.Fatal("lease takeover reused the fencing token")
	}
	if _, err := store.RenewJobLease(ctx, first, time.Minute, renewed.ExpiresAt.Add(time.Second)); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost for fenced worker, got %v", err)
	}
	if err := store.ReleaseJobLease(ctx, takeover); err != nil {
		t.Fatalf("ReleaseJobLease returned error: %v", err)
	}
	if err := store.ReleaseJobLease(ctx, takeover); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost from duplicate release, got %v", err)
	}
}

func TestSaveTransferPartAtomicallyUpdatesJobProgress(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	fixture := createUploadTransfer(t, store, "job_part_progress", now, 10, 4)
	job := fixture.Job
	if err := job.Start(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	var err error
	job, err = store.SaveJob(ctx, job, job.Revision)
	if err != nil {
		t.Fatalf("SaveJob running job returned error: %v", err)
	}
	lease, err := store.AcquireJobLease(ctx, job.ID, "worker-a", time.Minute, now.Add(3*time.Second))
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}

	part := fixture.Parts[0]
	part.Status = jobs.PartRunning
	part.Attempts = 1
	part.UpdatedAt = now.Add(4 * time.Second)
	part, job, err = store.SaveTransferPart(
		ctx,
		lease,
		part,
		part.Revision,
		job.Revision,
		now.Add(4*time.Second),
	)
	if err != nil {
		t.Fatalf("SaveTransferPart running returned error: %v", err)
	}
	if part.Revision != 2 || job.Revision != 4 {
		t.Fatalf("unexpected revisions after starting part: part=%d job=%d", part.Revision, job.Revision)
	}
	if job.Progress != (jobs.Progress{TotalBytes: 10}) {
		t.Fatalf("starting part changed byte progress: %+v", job.Progress)
	}

	part.Status = jobs.PartCompleted
	part.ETag = `"part-etag"`
	part.UpdatedAt = now.Add(5 * time.Second)
	part, job, err = store.SaveTransferPart(
		ctx,
		lease,
		part,
		part.Revision,
		job.Revision,
		now.Add(5*time.Second),
	)
	if err != nil {
		t.Fatalf("SaveTransferPart completed returned error: %v", err)
	}
	wantProgress := jobs.Progress{TotalBytes: 10, TransferredBytes: 4, CompletedParts: 1}
	if part.Revision != 3 || job.Revision != 5 || job.Progress != wantProgress {
		t.Fatalf("unexpected state after completing part: part=%+v job=%+v", part, job)
	}

	storedParts, err := store.ListTransferParts(ctx, job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	storedJob, err := store.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if !reflect.DeepEqual(storedParts[0], part) || !reflect.DeepEqual(storedJob, job) {
		t.Fatalf("part and progress were not persisted atomically: part=%+v job=%+v", storedParts[0], storedJob)
	}
}

func TestSaveTransferPartRollsBackOnJobConflict(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	fixture := createUploadTransfer(t, store, "job_part_conflict", now, 10, 4)
	lease, err := store.AcquireJobLease(ctx, fixture.Job.ID, "worker-a", time.Minute, now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}

	part := fixture.Parts[0]
	part.Status = jobs.PartRunning
	part.Attempts = 1
	part.UpdatedAt = now.Add(3 * time.Second)
	if _, _, err := store.SaveTransferPart(
		ctx,
		lease,
		part,
		part.Revision,
		fixture.Job.Revision-1,
		now.Add(3*time.Second),
	); !errors.Is(err, jobs.ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}

	storedParts, err := store.ListTransferParts(ctx, fixture.Job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	if !reflect.DeepEqual(storedParts[0], fixture.Parts[0]) {
		t.Fatalf("part update was not rolled back\nwant: %+v\n got: %+v", fixture.Parts[0], storedParts[0])
	}
}

func TestExpiredLeaseCannotUpdatePart(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	fixture := createUploadTransfer(t, store, "job_expired_lease", now, 10, 4)
	lease, err := store.AcquireJobLease(ctx, fixture.Job.ID, "worker-a", time.Second, now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}

	part := fixture.Parts[0]
	part.Status = jobs.PartRunning
	part.Attempts = 1
	part.UpdatedAt = lease.ExpiresAt.Add(-500 * time.Millisecond)
	if _, _, err := store.SaveTransferPart(
		ctx,
		lease,
		part,
		part.Revision,
		fixture.Job.Revision,
		lease.ExpiresAt,
	); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}
	storedParts, err := store.ListTransferParts(ctx, fixture.Job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	if !reflect.DeepEqual(storedParts[0], fixture.Parts[0]) {
		t.Fatalf("expired worker changed stored part: %+v", storedParts[0])
	}
}

func TestListRecoverableJobsExcludesActiveLeases(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)

	saveActiveJob := func(id jobs.ID, status jobs.Status, updatedAt time.Time) jobs.Job {
		t.Helper()
		job := newUploadJob(t, id, updatedAt.Add(-time.Minute))
		if err := job.Start(updatedAt.Add(-time.Second)); err != nil {
			t.Fatalf("Start(%s) returned error: %v", id, err)
		}
		if status == jobs.StatusRecovering {
			if err := job.MarkRecovering(updatedAt); err != nil {
				t.Fatalf("MarkRecovering(%s) returned error: %v", id, err)
			}
		}
		job, err := store.SaveJob(ctx, job, 0)
		if err != nil {
			t.Fatalf("SaveJob(%s) returned error: %v", id, err)
		}
		return job
	}

	expired := saveActiveJob("job_recover_expired", jobs.StatusRunning, now.Add(-3*time.Second))
	unleased := saveActiveJob("job_recover_unleased", jobs.StatusRecovering, now.Add(-2*time.Second))
	active := saveActiveJob("job_recover_active", jobs.StatusRunning, now.Add(-time.Second))
	cancellingJob := newUploadJob(t, "job_recover_cancelling", now.Add(-time.Minute))
	if err := cancellingJob.RequestCancel(now.Add(-1500 * time.Millisecond)); err != nil {
		t.Fatalf("RequestCancel returned error: %v", err)
	}
	cancellingJob, err := store.SaveJob(ctx, cancellingJob, 0)
	if err != nil {
		t.Fatalf("SaveJob(cancelling) returned error: %v", err)
	}
	if _, err := store.AcquireJobLease(ctx, expired.ID, "old-worker", time.Second, now.Add(-2*time.Second)); err != nil {
		t.Fatalf("AcquireJobLease expired returned error: %v", err)
	}
	if _, err := store.AcquireJobLease(ctx, active.ID, "active-worker", time.Minute, now.Add(-time.Second)); err != nil {
		t.Fatalf("AcquireJobLease active returned error: %v", err)
	}

	got, err := store.ListRecoverableJobs(ctx, now, 0)
	if err != nil {
		t.Fatalf("ListRecoverableJobs returned error: %v", err)
	}
	wantIDs := []jobs.ID{expired.ID, unleased.ID, cancellingJob.ID}
	if len(got) != len(wantIDs) {
		t.Fatalf("expected %d recoverable jobs, got %+v", len(wantIDs), got)
	}
	for index, id := range wantIDs {
		if got[index].ID != id {
			t.Fatalf("unexpected recovery order at %d: want %s, got %s", index, id, got[index].ID)
		}
	}
	limited, err := store.ListRecoverableJobs(ctx, now, 1)
	if err != nil {
		t.Fatalf("limited ListRecoverableJobs returned error: %v", err)
	}
	if len(limited) != 1 || limited[0].ID != expired.ID {
		t.Fatalf("unexpected limited recovery result: %+v", limited)
	}
}
