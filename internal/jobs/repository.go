package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	ErrNotFound   = errors.New("job not found")
	ErrConflict   = errors.New("repository revision conflict")
	ErrPlanExists = errors.New("transfer plan already exists")
	ErrLeaseHeld  = errors.New("job lease is held")
	ErrLeaseLost  = errors.New("job lease is no longer active")
)

// Repository is the persistence contract used by schedulers and transfer engines.
// Implementations must store enough state to recover unfinished jobs after a crash.
type Repository interface {
	SaveJob(ctx context.Context, job Job, expectedRevision int64) (Job, error)
	SaveLeasedJob(
		ctx context.Context,
		lease JobLease,
		job Job,
		expectedRevision int64,
		now time.Time,
	) (Job, error)
	FindJobByID(ctx context.Context, id ID) (Job, error)
	ListJobs(ctx context.Context, filter ListFilter) ([]Job, error)
	DeleteJob(ctx context.Context, id ID) error

	CreateTransferPlan(
		ctx context.Context,
		plan TransferPlan,
		parts []TransferPart,
		expectedJobRevision int64,
	) (TransferPlan, Job, error)
	FindTransferPlan(ctx context.Context, jobID ID) (TransferPlan, error)
	UpdateTransferPlan(
		ctx context.Context,
		lease JobLease,
		plan TransferPlan,
		expectedRevision int64,
		now time.Time,
	) (TransferPlan, error)
	ListTransferParts(ctx context.Context, jobID ID) ([]TransferPart, error)
	SaveTransferPart(
		ctx context.Context,
		lease JobLease,
		part TransferPart,
		expectedPartRevision int64,
		expectedJobRevision int64,
		now time.Time,
	) (TransferPart, Job, error)

	AcquireJobLease(ctx context.Context, jobID ID, owner string, ttl time.Duration, now time.Time) (JobLease, error)
	RenewJobLease(ctx context.Context, lease JobLease, ttl time.Duration, now time.Time) (JobLease, error)
	ReleaseJobLease(ctx context.Context, lease JobLease) error
	CheckJobLease(ctx context.Context, lease JobLease, now time.Time) error
	ListRecoverableJobs(ctx context.Context, now time.Time, limit int) ([]Job, error)
}

// ListFilter limits repository scans. Zero values intentionally mean "no filter".
type ListFilter struct {
	Statuses []Status
	Limit    int
}

func (f ListFilter) Validate() error {
	if f.Limit < 0 {
		return errors.New("limit cannot be negative")
	}
	seen := make(map[Status]struct{}, len(f.Statuses))
	for _, status := range f.Statuses {
		if err := status.Validate(); err != nil {
			return fmt.Errorf("status filter: %w", err)
		}
		if _, ok := seen[status]; ok {
			return fmt.Errorf("duplicate status filter %q", status)
		}
		seen[status] = struct{}{}
	}
	return nil
}
