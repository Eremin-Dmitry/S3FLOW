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

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

const acquireLeaseSQL = `INSERT INTO job_leases (
	job_id, owner, token, acquired_at, expires_at
) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(job_id) DO UPDATE SET
	owner = excluded.owner,
	token = excluded.token,
	acquired_at = excluded.acquired_at,
	expires_at = excluded.expires_at
WHERE job_leases.expires_at <= ?`

func (s *Store) AcquireJobLease(
	ctx context.Context,
	jobID jobs.ID,
	owner string,
	ttl time.Duration,
	now time.Time,
) (jobs.JobLease, error) {
	if ctx == nil {
		return jobs.JobLease{}, errors.New("sqlite context is nil")
	}
	if strings.TrimSpace(string(jobID)) == "" {
		return jobs.JobLease{}, errors.New("lease job id cannot be empty")
	}
	if strings.TrimSpace(owner) == "" || strings.TrimSpace(owner) != owner {
		return jobs.JobLease{}, errors.New("lease owner cannot be empty or contain surrounding whitespace")
	}
	if ttl <= 0 {
		return jobs.JobLease{}, errors.New("lease TTL must be positive")
	}
	if now.IsZero() {
		return jobs.JobLease{}, errors.New("lease acquisition time cannot be zero")
	}
	now = now.UTC()
	expiresAt := now.Add(ttl)
	if !expiresAt.After(now) {
		return jobs.JobLease{}, errors.New("lease expiration overflow")
	}
	token, err := jobs.NewLeaseToken()
	if err != nil {
		return jobs.JobLease{}, err
	}
	lease := jobs.JobLease{
		JobID:      jobID,
		Owner:      owner,
		Token:      token,
		AcquiredAt: now,
		ExpiresAt:  expiresAt,
	}
	if err := lease.Validate(); err != nil {
		return jobs.JobLease{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.execLocked(ctx, `BEGIN IMMEDIATE`); err != nil {
		return jobs.JobLease{}, err
	}
	job, err := s.findJobByIDLocked(ctx, jobID)
	if err != nil {
		return jobs.JobLease{}, s.rollbackLocked(err)
	}
	if job.Status.IsTerminal() {
		return jobs.JobLease{}, s.rollbackLocked(errors.New("cannot lease a terminal job"))
	}
	changes, err := s.execChangesLocked(
		ctx,
		acquireLeaseSQL,
		string(jobID),
		owner,
		token,
		formatTime(now),
		formatTime(expiresAt),
		formatTime(now),
	)
	if err != nil {
		return jobs.JobLease{}, s.rollbackLocked(err)
	}
	if changes == 0 {
		return jobs.JobLease{}, s.rollbackLocked(jobs.ErrLeaseHeld)
	}
	if err := s.execLocked(ctx, `COMMIT`); err != nil {
		return jobs.JobLease{}, s.rollbackLocked(err)
	}
	return lease, nil
}

func (s *Store) RenewJobLease(
	ctx context.Context,
	lease jobs.JobLease,
	ttl time.Duration,
	now time.Time,
) (jobs.JobLease, error) {
	if ctx == nil {
		return jobs.JobLease{}, errors.New("sqlite context is nil")
	}
	if err := lease.Validate(); err != nil {
		return jobs.JobLease{}, err
	}
	if ttl <= 0 {
		return jobs.JobLease{}, errors.New("lease TTL must be positive")
	}
	if now.IsZero() {
		return jobs.JobLease{}, errors.New("lease renewal time cannot be zero")
	}
	now = now.UTC()
	if now.Before(lease.AcquiredAt) {
		return jobs.JobLease{}, errors.New("lease renewal cannot precede acquisition")
	}
	expiresAt := now.Add(ttl)
	if !expiresAt.After(now) {
		return jobs.JobLease{}, errors.New("lease expiration overflow")
	}
	if !expiresAt.After(lease.ExpiresAt) {
		return jobs.JobLease{}, errors.New("lease renewal must extend expiration")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	changes, err := s.execChangesLocked(
		ctx,
		`UPDATE job_leases
		 SET expires_at = ?
		 WHERE job_id = ? AND owner = ? AND token = ? AND acquired_at = ?
		 AND expires_at > ? AND expires_at < ?`,
		formatTime(expiresAt),
		string(lease.JobID),
		lease.Owner,
		lease.Token,
		formatTime(lease.AcquiredAt),
		formatTime(now),
		formatTime(expiresAt),
	)
	if err != nil {
		return jobs.JobLease{}, err
	}
	if changes == 0 {
		return jobs.JobLease{}, jobs.ErrLeaseLost
	}
	lease.ExpiresAt = expiresAt
	return lease, nil
}

func (s *Store) ReleaseJobLease(ctx context.Context, lease jobs.JobLease) error {
	if ctx == nil {
		return errors.New("sqlite context is nil")
	}
	if err := lease.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	changes, err := s.execChangesLocked(
		ctx,
		`DELETE FROM job_leases WHERE job_id = ? AND owner = ? AND token = ?`,
		string(lease.JobID),
		lease.Owner,
		lease.Token,
	)
	if err != nil {
		return err
	}
	if changes == 0 {
		return jobs.ErrLeaseLost
	}
	return nil
}

func (s *Store) CheckJobLease(ctx context.Context, lease jobs.JobLease, now time.Time) error {
	if ctx == nil {
		return errors.New("sqlite context is nil")
	}
	if now.IsZero() {
		return errors.New("lease check time cannot be zero")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.assertLeaseLocked(ctx, lease, now.UTC())
}

func (s *Store) ListRecoverableJobs(ctx context.Context, now time.Time, limit int) ([]jobs.Job, error) {
	if ctx == nil {
		return nil, errors.New("sqlite context is nil")
	}
	if now.IsZero() {
		return nil, errors.New("recovery query time cannot be zero")
	}
	if limit < 0 {
		return nil, errors.New("recovery query limit cannot be negative")
	}

	query := `SELECT ` + jobColumns + `
		FROM jobs
		WHERE status IN (?, ?, ?)
		AND NOT EXISTS (
			SELECT 1 FROM job_leases
			WHERE job_leases.job_id = jobs.id
			AND job_leases.expires_at > ?
		)
		ORDER BY updated_at ASC, id ASC`
	args := []any{
		string(jobs.StatusRunning),
		string(jobs.StatusRecovering),
		string(jobs.StatusCancelling),
		formatTime(now.UTC()),
	}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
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
			return nil, fmt.Errorf("list recoverable jobs: %s", s.sqliteError(rc))
		}
	}
}

func (s *Store) assertLeaseLocked(ctx context.Context, lease jobs.JobLease, at time.Time) error {
	if err := lease.Validate(); err != nil {
		return err
	}
	if at.IsZero() {
		return errors.New("lease assertion time cannot be zero")
	}
	stmt, err := s.prepare(`SELECT owner, token, acquired_at, expires_at FROM job_leases WHERE job_id = ?`)
	if err != nil {
		return err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, []any{string(lease.JobID)}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	rc := C.sqlite3_step(stmt)
	switch rc {
	case C.SQLITE_DONE:
		return jobs.ErrLeaseLost
	case C.SQLITE_ROW:
		acquiredAt, err := parseTime(columnText(stmt, 2))
		if err != nil {
			return fmt.Errorf("parse lease acquired_at: %w", err)
		}
		expiresAt, err := parseTime(columnText(stmt, 3))
		if err != nil {
			return fmt.Errorf("parse lease expires_at: %w", err)
		}
		stored := jobs.JobLease{
			JobID:      lease.JobID,
			Owner:      columnText(stmt, 0),
			Token:      columnText(stmt, 1),
			AcquiredAt: acquiredAt,
			ExpiresAt:  expiresAt,
		}
		at = at.UTC()
		if stored.Owner != lease.Owner ||
			stored.Token != lease.Token ||
			!stored.AcquiredAt.Equal(lease.AcquiredAt) ||
			!stored.ActiveAt(at) {
			return jobs.ErrLeaseLost
		}
		return nil
	default:
		return fmt.Errorf("read job lease: %s", s.sqliteError(rc))
	}
}
