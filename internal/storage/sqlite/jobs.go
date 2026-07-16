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

const timeLayout = time.RFC3339Nano

const upsertJobSQL = `INSERT INTO jobs (
	id, direction,
	source_kind, source_path, source_bucket, source_key,
	destination_kind, destination_path, destination_bucket, destination_key,
	status,
	total_bytes, transferred_bytes, completed_parts, failed_parts,
	part_size_bytes, min_concurrency, initial_concurrency, max_concurrency,
	failure_reason, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	direction = excluded.direction,
	source_kind = excluded.source_kind,
	source_path = excluded.source_path,
	source_bucket = excluded.source_bucket,
	source_key = excluded.source_key,
	destination_kind = excluded.destination_kind,
	destination_path = excluded.destination_path,
	destination_bucket = excluded.destination_bucket,
	destination_key = excluded.destination_key,
	status = excluded.status,
	total_bytes = excluded.total_bytes,
	transferred_bytes = excluded.transferred_bytes,
	completed_parts = excluded.completed_parts,
	failed_parts = excluded.failed_parts,
	part_size_bytes = excluded.part_size_bytes,
	min_concurrency = excluded.min_concurrency,
	initial_concurrency = excluded.initial_concurrency,
	max_concurrency = excluded.max_concurrency,
	failure_reason = excluded.failure_reason,
	updated_at = excluded.updated_at`

// SaveJob inserts or replaces a durable job snapshot.
func (s *Store) SaveJob(ctx context.Context, job jobs.Job) error {
	if err := job.Validate(); err != nil {
		return fmt.Errorf("validate job before save: %w", err)
	}

	return s.exec(ctx, upsertJobSQL,
		string(job.ID), string(job.Direction),
		string(job.Source.Kind), job.Source.Path, job.Source.Bucket, job.Source.Key,
		string(job.Destination.Kind), job.Destination.Path, job.Destination.Bucket, job.Destination.Key,
		string(job.Status),
		job.Progress.TotalBytes, job.Progress.TransferredBytes, job.Progress.CompletedParts, job.Progress.FailedParts,
		job.Policy.PartSizeBytes, job.Policy.MinConcurrency, job.Policy.InitialConcurrency, job.Policy.MaxConcurrency,
		strings.TrimSpace(job.FailureReason), formatTime(job.CreatedAt), formatTime(job.UpdatedAt),
	)
}

func (s *Store) FindJobByID(ctx context.Context, id jobs.ID) (jobs.Job, error) {
	if strings.TrimSpace(string(id)) == "" {
		return jobs.Job{}, errors.New("job id cannot be empty")
	}

	query := `SELECT ` + jobColumns + ` FROM jobs WHERE id = ?`

	s.mu.Lock()
	defer s.mu.Unlock()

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
	failure_reason, created_at, updated_at`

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
		return time.Time{}, err
	}
	return parsed.UTC(), nil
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
