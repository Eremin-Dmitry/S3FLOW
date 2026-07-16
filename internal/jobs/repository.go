package jobs

import (
	"context"
	"errors"
	"fmt"
)

var ErrNotFound = errors.New("job not found")

// Repository is the persistence contract used by schedulers and transfer engines.
// Implementations must store enough state to recover unfinished jobs after a crash.
type Repository interface {
	SaveJob(ctx context.Context, job Job) error
	FindJobByID(ctx context.Context, id ID) (Job, error)
	ListJobs(ctx context.Context, filter ListFilter) ([]Job, error)
	DeleteJob(ctx context.Context, id ID) error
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
