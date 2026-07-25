package sqlite

/*
#include <sqlite3.h>
*/
import "C"

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unsafe"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

const timeLayout = "2006-01-02T15:04:05.000000000Z"

const insertJobSQL = `INSERT INTO jobs (
	id, direction,
	source_kind, source_path, source_bucket, source_key,
	destination_kind, destination_path, destination_bucket, destination_key,
	status,
	total_bytes, transferred_bytes, completed_parts, failed_parts,
	part_size_bytes, min_concurrency, initial_concurrency, max_concurrency,
	failure_reason, created_at, updated_at, revision
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO NOTHING`

const updateJobSQL = `UPDATE jobs SET
	direction = ?,
	source_kind = ?,
	source_path = ?,
	source_bucket = ?,
	source_key = ?,
	destination_kind = ?,
	destination_path = ?,
	destination_bucket = ?,
	destination_key = ?,
	status = ?,
	total_bytes = ?,
	transferred_bytes = ?,
	completed_parts = ?,
	failed_parts = ?,
	part_size_bytes = ?,
	min_concurrency = ?,
	initial_concurrency = ?,
	max_concurrency = ?,
	failure_reason = ?,
	updated_at = ?,
	revision = ?
WHERE id = ? AND revision = ?`

// SaveJob creates or compare-and-swaps a durable job snapshot. Revision zero
// means creation; persisted jobs start at revision one.
func (s *Store) SaveJob(ctx context.Context, job jobs.Job, expectedRevision int64) (jobs.Job, error) {
	if ctx == nil {
		return jobs.Job{}, errors.New("sqlite context is nil")
	}
	if expectedRevision < 0 || job.Revision != expectedRevision {
		return jobs.Job{}, errors.New("job revision must equal the expected revision")
	}

	candidate := job
	candidate.Revision = expectedRevision + 1
	if err := candidate.Validate(); err != nil {
		return jobs.Job{}, fmt.Errorf("validate job before save: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if expectedRevision == 0 {
		changes, err := s.execChangesLocked(ctx, insertJobSQL, jobInsertArgs(candidate)...)
		if err != nil {
			return jobs.Job{}, err
		}
		if changes == 0 {
			return jobs.Job{}, jobs.ErrConflict
		}
		return candidate, nil
	}

	existing, err := s.findJobByIDLocked(ctx, job.ID)
	if err != nil {
		return jobs.Job{}, err
	}
	if existing.Revision != expectedRevision {
		return jobs.Job{}, jobs.ErrConflict
	}
	if existing.Direction != job.Direction ||
		existing.Source != job.Source ||
		existing.Destination != job.Destination ||
		!existing.CreatedAt.Equal(job.CreatedAt) {
		return jobs.Job{}, errors.New("immutable job fields cannot be changed")
	}
	if job.UpdatedAt.Before(existing.UpdatedAt) {
		return jobs.Job{}, errors.New("job update time cannot move backwards")
	}

	if err := s.updateJobLocked(ctx, candidate, expectedRevision); err != nil {
		return jobs.Job{}, err
	}
	return candidate, nil
}

// SaveLeasedJob compare-and-swaps a worker-owned job while checking its lease
// in the same SQLite write transaction.
func (s *Store) SaveLeasedJob(
	ctx context.Context,
	lease jobs.JobLease,
	job jobs.Job,
	expectedRevision int64,
	now time.Time,
) (jobs.Job, error) {
	if ctx == nil {
		return jobs.Job{}, errors.New("sqlite context is nil")
	}
	if expectedRevision <= 0 || job.Revision != expectedRevision {
		return jobs.Job{}, errors.New("leased job revision must equal the positive expected revision")
	}
	if lease.JobID != job.ID {
		return jobs.Job{}, errors.New("lease and job ids must match")
	}
	if now.IsZero() {
		return jobs.Job{}, errors.New("leased job save operation time cannot be zero")
	}
	now = now.UTC()
	if job.UpdatedAt.After(now) {
		return jobs.Job{}, errors.New("leased job update time cannot be in the future")
	}

	candidate := job
	candidate.Revision = expectedRevision + 1
	if err := candidate.Validate(); err != nil {
		return jobs.Job{}, fmt.Errorf("validate leased job before save: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.execLocked(ctx, `BEGIN IMMEDIATE`); err != nil {
		return jobs.Job{}, err
	}
	if err := s.assertLeaseLocked(ctx, lease, now); err != nil {
		return jobs.Job{}, s.rollbackLocked(err)
	}
	existing, err := s.findJobByIDLocked(ctx, job.ID)
	if err != nil {
		return jobs.Job{}, s.rollbackLocked(err)
	}
	if existing.Revision != expectedRevision {
		return jobs.Job{}, s.rollbackLocked(jobs.ErrConflict)
	}
	if existing.Direction != job.Direction ||
		existing.Source != job.Source ||
		existing.Destination != job.Destination ||
		!existing.CreatedAt.Equal(job.CreatedAt) {
		return jobs.Job{}, s.rollbackLocked(errors.New("immutable job fields cannot be changed"))
	}
	if job.UpdatedAt.Before(existing.UpdatedAt) {
		return jobs.Job{}, s.rollbackLocked(errors.New("job update time cannot move backwards"))
	}
	if err := s.updateJobLocked(ctx, candidate, expectedRevision); err != nil {
		return jobs.Job{}, s.rollbackLocked(err)
	}
	if err := s.execLocked(ctx, `COMMIT`); err != nil {
		return jobs.Job{}, s.rollbackLocked(err)
	}
	return candidate, nil
}

func (s *Store) updateJobLocked(ctx context.Context, job jobs.Job, expectedRevision int64) error {
	changes, err := s.execChangesLocked(ctx, updateJobSQL, jobUpdateArgs(job, expectedRevision)...)
	if err != nil {
		return err
	}
	if changes == 0 {
		return jobs.ErrConflict
	}
	return nil
}

func (s *Store) FindJobByID(ctx context.Context, id jobs.ID) (jobs.Job, error) {
	if ctx == nil {
		return jobs.Job{}, errors.New("sqlite context is nil")
	}
	if strings.TrimSpace(string(id)) == "" {
		return jobs.Job{}, errors.New("job id cannot be empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.findJobByIDLocked(ctx, id)
}

func (s *Store) findJobByIDLocked(ctx context.Context, id jobs.ID) (jobs.Job, error) {
	query := `SELECT ` + jobColumns + ` FROM jobs WHERE id = ?`
	stmt, err := s.prepare(query)
	if err != nil {
		return jobs.Job{}, err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, []any{string(id)}); err != nil {
		return jobs.Job{}, err
	}
	if err := ctx.Err(); err != nil {
		return jobs.Job{}, err
	}
	rc := C.sqlite3_step(stmt)
	switch rc {
	case C.SQLITE_ROW:
		job, err := scanJob(stmt)
		if err != nil {
			return jobs.Job{}, err
		}
		return job, ctx.Err()
	case C.SQLITE_DONE:
		return jobs.Job{}, jobs.ErrNotFound
	default:
		return jobs.Job{}, fmt.Errorf("find job by id: %s", s.sqliteError(rc))
	}
}

func (s *Store) ListJobs(ctx context.Context, filter jobs.ListFilter) ([]jobs.Job, error) {
	if ctx == nil {
		return nil, errors.New("sqlite context is nil")
	}
	if err := filter.Validate(); err != nil {
		return nil, err
	}

	query := `SELECT ` + jobColumns + ` FROM jobs`
	args := make([]any, 0, len(filter.Statuses)+1)
	if len(filter.Statuses) > 0 {
		placeholders := make([]string, len(filter.Statuses))
		for index, status := range filter.Statuses {
			placeholders[index] = "?"
			args = append(args, string(status))
		}
		query += ` WHERE status IN (` + strings.Join(placeholders, ", ") + `)`
	}
	query += ` ORDER BY updated_at DESC, id ASC`
	if filter.Limit > 0 {
		query += ` LIMIT ?`
		args = append(args, filter.Limit)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	stmt, err := s.prepare(query)
	if err != nil {
		return nil, err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, args); err != nil {
		return nil, err
	}

	result := make([]jobs.Job, 0)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rc := C.sqlite3_step(stmt)
		switch rc {
		case C.SQLITE_ROW:
			job, err := scanJob(stmt)
			if err != nil {
				return nil, err
			}
			result = append(result, job)
		case C.SQLITE_DONE:
			return result, ctx.Err()
		default:
			return nil, fmt.Errorf("list jobs: %s", s.sqliteError(rc))
		}
	}
}

func (s *Store) DeleteJob(ctx context.Context, id jobs.ID) error {
	if strings.TrimSpace(string(id)) == "" {
		return errors.New("job id cannot be empty")
	}
	return s.exec(ctx, `DELETE FROM jobs WHERE id = ?`, string(id))
}

const jobColumns = `id, direction,
	source_kind, source_path, source_bucket, source_key,
	destination_kind, destination_path, destination_bucket, destination_key,
	status,
	total_bytes, transferred_bytes, completed_parts, failed_parts,
	part_size_bytes, min_concurrency, initial_concurrency, max_concurrency,
	failure_reason, created_at, updated_at, revision`

func scanJob(stmt *C.sqlite3_stmt) (jobs.Job, error) {
	createdAt, err := parseTime(columnText(stmt, 20))
	if err != nil {
		return jobs.Job{}, fmt.Errorf("parse created_at: %w", err)
	}
	updatedAt, err := parseTime(columnText(stmt, 21))
	if err != nil {
		return jobs.Job{}, fmt.Errorf("parse updated_at: %w", err)
	}

	job := jobs.Job{
		ID:        jobs.ID(columnText(stmt, 0)),
		Direction: jobs.Direction(columnText(stmt, 1)),
		Source: jobs.Location{
			Kind:   jobs.LocationKind(columnText(stmt, 2)),
			Path:   columnText(stmt, 3),
			Bucket: columnText(stmt, 4),
			Key:    columnText(stmt, 5),
		},
		Destination: jobs.Location{
			Kind:   jobs.LocationKind(columnText(stmt, 6)),
			Path:   columnText(stmt, 7),
			Bucket: columnText(stmt, 8),
			Key:    columnText(stmt, 9),
		},
		Status: jobs.Status(columnText(stmt, 10)),
		Progress: jobs.Progress{
			TotalBytes:       columnInt64(stmt, 11),
			TransferredBytes: columnInt64(stmt, 12),
			CompletedParts:   columnInt64(stmt, 13),
			FailedParts:      columnInt64(stmt, 14),
		},
		Policy: jobs.TransferPolicy{
			PartSizeBytes:      columnInt64(stmt, 15),
			MinConcurrency:     int(columnInt64(stmt, 16)),
			InitialConcurrency: int(columnInt64(stmt, 17)),
			MaxConcurrency:     int(columnInt64(stmt, 18)),
		},
		FailureReason: columnText(stmt, 19),
		CreatedAt:     createdAt,
		UpdatedAt:     updatedAt,
		Revision:      columnInt64(stmt, 22),
	}
	if err := job.Validate(); err != nil {
		return jobs.Job{}, fmt.Errorf("stored job %q is invalid: %w", job.ID, err)
	}
	return job, nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func parseTime(value string) (time.Time, error) {
	parsed, err := time.Parse(timeLayout, value)
	if err != nil {
		parsed, err = time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return time.Time{}, err
		}
	}
	return parsed.UTC(), nil
}

func formatOptionalTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return formatTime(value)
}

func parseOptionalTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	return parseTime(value)
}

func jobInsertArgs(job jobs.Job) []any {
	return []any{
		string(job.ID), string(job.Direction),
		string(job.Source.Kind), job.Source.Path, job.Source.Bucket, job.Source.Key,
		string(job.Destination.Kind), job.Destination.Path, job.Destination.Bucket, job.Destination.Key,
		string(job.Status),
		job.Progress.TotalBytes, job.Progress.TransferredBytes, job.Progress.CompletedParts, job.Progress.FailedParts,
		job.Policy.PartSizeBytes, job.Policy.MinConcurrency, job.Policy.InitialConcurrency, job.Policy.MaxConcurrency,
		job.FailureReason, formatTime(job.CreatedAt), formatTime(job.UpdatedAt), job.Revision,
	}
}

func jobUpdateArgs(job jobs.Job, expectedRevision int64) []any {
	return []any{
		string(job.Direction),
		string(job.Source.Kind), job.Source.Path, job.Source.Bucket, job.Source.Key,
		string(job.Destination.Kind), job.Destination.Path, job.Destination.Bucket, job.Destination.Key,
		string(job.Status),
		job.Progress.TotalBytes, job.Progress.TransferredBytes, job.Progress.CompletedParts, job.Progress.FailedParts,
		job.Policy.PartSizeBytes, job.Policy.MinConcurrency, job.Policy.InitialConcurrency, job.Policy.MaxConcurrency,
		job.FailureReason, formatTime(job.UpdatedAt), job.Revision,
		string(job.ID), expectedRevision,
	}
}

func columnText(stmt *C.sqlite3_stmt, index int) string {
	value := C.sqlite3_column_text(stmt, C.int(index))
	if value == nil {
		return ""
	}
	return C.GoString((*C.char)(unsafe.Pointer(value)))
}

func columnInt64(stmt *C.sqlite3_stmt, index int) int64 {
	return int64(C.sqlite3_column_int64(stmt, C.int(index)))
}
