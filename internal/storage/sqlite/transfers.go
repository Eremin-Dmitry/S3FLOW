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

const insertTransferPlanSQL = `INSERT INTO transfer_plans (
	job_id, revision, direction,
	source_kind, source_path, source_bucket, source_key,
	source_exists, source_size_bytes, source_modified_at, source_etag, source_version_id,
	destination_kind, destination_path, destination_bucket, destination_key,
	destination_exists, destination_size_bytes, destination_modified_at, destination_etag, destination_version_id,
	total_bytes, part_size_bytes, part_count, multipart_upload_id, temporary_local_path,
	created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(job_id) DO NOTHING`

const transferPlanColumns = `job_id, revision, direction,
	source_kind, source_path, source_bucket, source_key,
	source_exists, source_size_bytes, source_modified_at, source_etag, source_version_id,
	destination_kind, destination_path, destination_bucket, destination_key,
	destination_exists, destination_size_bytes, destination_modified_at, destination_etag, destination_version_id,
	total_bytes, part_size_bytes, part_count, multipart_upload_id, temporary_local_path,
	created_at, updated_at`

const insertTransferPartSQL = `INSERT INTO transfer_parts (
	job_id, part_number, revision, offset_bytes, size_bytes, status,
	etag, checksum_algorithm, checksum_value, attempts, last_error, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

const transferPartColumns = `job_id, part_number, revision, offset_bytes, size_bytes, status,
	etag, checksum_algorithm, checksum_value, attempts, last_error, updated_at`

func (s *Store) CreateTransferPlan(
	ctx context.Context,
	plan jobs.TransferPlan,
	parts []jobs.TransferPart,
	expectedJobRevision int64,
) (jobs.TransferPlan, jobs.Job, error) {
	if ctx == nil {
		return jobs.TransferPlan{}, jobs.Job{}, errors.New("sqlite context is nil")
	}
	if expectedJobRevision <= 0 {
		return jobs.TransferPlan{}, jobs.Job{}, errors.New("persisted job revision must be positive")
	}
	if plan.Revision != 0 {
		return jobs.TransferPlan{}, jobs.Job{}, errors.New("new transfer plan revision must be zero")
	}
	if err := plan.Validate(); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, fmt.Errorf("validate transfer plan: %w", err)
	}
	if err := validateNewPlanParts(plan, parts); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.execLocked(ctx, `BEGIN IMMEDIATE`); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, err
	}

	job, err := s.findJobByIDLocked(ctx, plan.JobID)
	if err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if job.Revision != expectedJobRevision {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(jobs.ErrConflict)
	}
	if job.Status.IsTerminal() {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(errors.New("cannot persist a plan for a terminal job"))
	}
	if job.Direction != plan.Direction ||
		job.Source != plan.Source.Location ||
		job.Destination != plan.Destination.Location {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(errors.New("transfer plan does not match persisted job"))
	}
	if job.Progress.TransferredBytes != 0 ||
		job.Progress.CompletedParts != 0 ||
		job.Progress.FailedParts != 0 ||
		(job.Progress.TotalBytes != 0 && job.Progress.TotalBytes != plan.TotalBytes) {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(errors.New("cannot create a transfer plan after execution progress"))
	}
	if plan.CreatedAt.Before(job.UpdatedAt) {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(errors.New("transfer plan time cannot precede the persisted job update"))
	}

	persistedPlan := plan
	persistedPlan.Revision = 1
	if err := persistedPlan.Validate(); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	changes, err := s.execChangesLocked(ctx, insertTransferPlanSQL, transferPlanArgs(persistedPlan)...)
	if err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if changes == 0 {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(jobs.ErrPlanExists)
	}

	for _, part := range parts {
		persistedPart := part
		persistedPart.Revision = 1
		if _, err := s.execChangesLocked(ctx, insertTransferPartSQL, transferPartArgs(persistedPart)...); err != nil {
			return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
		}
	}

	persistedJob := job
	if err := persistedJob.ApplyProgress(jobs.Progress{TotalBytes: plan.TotalBytes}, plan.CreatedAt); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	persistedJob.Revision = expectedJobRevision + 1
	if err := persistedJob.Validate(); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if err := s.updateJobLocked(ctx, persistedJob, expectedJobRevision); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if err := s.execLocked(ctx, `COMMIT`); err != nil {
		return jobs.TransferPlan{}, jobs.Job{}, s.rollbackLocked(err)
	}
	return persistedPlan, persistedJob, nil
}

func (s *Store) FindTransferPlan(ctx context.Context, jobID jobs.ID) (jobs.TransferPlan, error) {
	if ctx == nil {
		return jobs.TransferPlan{}, errors.New("sqlite context is nil")
	}
	if strings.TrimSpace(string(jobID)) == "" {
		return jobs.TransferPlan{}, errors.New("transfer plan job id cannot be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.findTransferPlanLocked(ctx, jobID)
}

func (s *Store) findTransferPlanLocked(ctx context.Context, jobID jobs.ID) (jobs.TransferPlan, error) {
	stmt, err := s.prepare(`SELECT ` + transferPlanColumns + ` FROM transfer_plans WHERE job_id = ?`)
	if err != nil {
		return jobs.TransferPlan{}, err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, []any{string(jobID)}); err != nil {
		return jobs.TransferPlan{}, err
	}
	if err := ctx.Err(); err != nil {
		return jobs.TransferPlan{}, err
	}
	rc := C.sqlite3_step(stmt)
	switch rc {
	case C.SQLITE_ROW:
		return scanTransferPlan(stmt)
	case C.SQLITE_DONE:
		return jobs.TransferPlan{}, jobs.ErrNotFound
	default:
		return jobs.TransferPlan{}, fmt.Errorf("find transfer plan: %s", s.sqliteError(rc))
	}
}

func (s *Store) UpdateTransferPlan(
	ctx context.Context,
	lease jobs.JobLease,
	plan jobs.TransferPlan,
	expectedRevision int64,
	now time.Time,
) (jobs.TransferPlan, error) {
	if ctx == nil {
		return jobs.TransferPlan{}, errors.New("sqlite context is nil")
	}
	if now.IsZero() {
		return jobs.TransferPlan{}, errors.New("transfer plan update operation time cannot be zero")
	}
	if expectedRevision <= 0 || plan.Revision != expectedRevision {
		return jobs.TransferPlan{}, errors.New("transfer plan revision must equal the positive expected revision")
	}
	if lease.JobID != plan.JobID {
		return jobs.TransferPlan{}, errors.New("lease and transfer plan job ids must match")
	}

	candidate := plan
	candidate.Revision = expectedRevision + 1
	if err := candidate.Validate(); err != nil {
		return jobs.TransferPlan{}, fmt.Errorf("validate transfer plan update: %w", err)
	}
	now = now.UTC()
	if candidate.UpdatedAt.After(now) {
		return jobs.TransferPlan{}, errors.New("transfer plan update time cannot be in the future")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.execLocked(ctx, `BEGIN IMMEDIATE`); err != nil {
		return jobs.TransferPlan{}, err
	}
	if err := s.assertLeaseLocked(ctx, lease, now); err != nil {
		return jobs.TransferPlan{}, s.rollbackLocked(err)
	}
	existing, err := s.findTransferPlanLocked(ctx, plan.JobID)
	if err != nil {
		return jobs.TransferPlan{}, s.rollbackLocked(err)
	}
	if existing.Revision != expectedRevision {
		return jobs.TransferPlan{}, s.rollbackLocked(jobs.ErrConflict)
	}
	if !samePlanImmutableFields(existing, plan) {
		return jobs.TransferPlan{}, s.rollbackLocked(errors.New("immutable transfer plan fields cannot be changed"))
	}
	if candidate.UpdatedAt.Before(existing.UpdatedAt) {
		return jobs.TransferPlan{}, s.rollbackLocked(errors.New("transfer plan update time cannot move backwards"))
	}

	changes, err := s.execChangesLocked(
		ctx,
		`UPDATE transfer_plans
		 SET multipart_upload_id = ?, updated_at = ?, revision = ?
		 WHERE job_id = ? AND revision = ?`,
		candidate.MultipartUploadID,
		formatTime(candidate.UpdatedAt),
		candidate.Revision,
		string(candidate.JobID),
		expectedRevision,
	)
	if err != nil {
		return jobs.TransferPlan{}, s.rollbackLocked(err)
	}
	if changes == 0 {
		return jobs.TransferPlan{}, s.rollbackLocked(jobs.ErrConflict)
	}
	if err := s.execLocked(ctx, `COMMIT`); err != nil {
		return jobs.TransferPlan{}, s.rollbackLocked(err)
	}
	return candidate, nil
}

func (s *Store) ListTransferParts(ctx context.Context, jobID jobs.ID) ([]jobs.TransferPart, error) {
	if ctx == nil {
		return nil, errors.New("sqlite context is nil")
	}
	if strings.TrimSpace(string(jobID)) == "" {
		return nil, errors.New("transfer part job id cannot be empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	stmt, err := s.prepare(
		`SELECT ` + transferPartColumns + ` FROM transfer_parts WHERE job_id = ? ORDER BY part_number ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, []any{string(jobID)}); err != nil {
		return nil, err
	}

	result := make([]jobs.TransferPart, 0)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rc := C.sqlite3_step(stmt)
		switch rc {
		case C.SQLITE_ROW:
			part, err := scanTransferPart(stmt)
			if err != nil {
				return nil, err
			}
			result = append(result, part)
		case C.SQLITE_DONE:
			return result, ctx.Err()
		default:
			return nil, fmt.Errorf("list transfer parts: %s", s.sqliteError(rc))
		}
	}
}

func (s *Store) SaveTransferPart(
	ctx context.Context,
	lease jobs.JobLease,
	part jobs.TransferPart,
	expectedPartRevision int64,
	expectedJobRevision int64,
	now time.Time,
) (jobs.TransferPart, jobs.Job, error) {
	if ctx == nil {
		return jobs.TransferPart{}, jobs.Job{}, errors.New("sqlite context is nil")
	}
	if now.IsZero() {
		return jobs.TransferPart{}, jobs.Job{}, errors.New("transfer part save operation time cannot be zero")
	}
	if expectedPartRevision <= 0 || part.Revision != expectedPartRevision {
		return jobs.TransferPart{}, jobs.Job{}, errors.New("transfer part revision must equal the positive expected revision")
	}
	if expectedJobRevision <= 0 {
		return jobs.TransferPart{}, jobs.Job{}, errors.New("expected job revision must be positive")
	}
	if lease.JobID != part.JobID {
		return jobs.TransferPart{}, jobs.Job{}, errors.New("lease and transfer part job ids must match")
	}

	candidatePart := part
	candidatePart.Revision = expectedPartRevision + 1
	if err := candidatePart.Validate(); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, fmt.Errorf("validate transfer part update: %w", err)
	}
	now = now.UTC()
	if candidatePart.UpdatedAt.After(now) {
		return jobs.TransferPart{}, jobs.Job{}, errors.New("transfer part update time cannot be in the future")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.execLocked(ctx, `BEGIN IMMEDIATE`); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, err
	}
	if err := s.assertLeaseLocked(ctx, lease, now); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	existingPart, err := s.findTransferPartLocked(ctx, part.JobID, part.Number)
	if err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if existingPart.Revision != expectedPartRevision {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(jobs.ErrConflict)
	}
	if existingPart.JobID != part.JobID ||
		existingPart.Number != part.Number ||
		existingPart.OffsetBytes != part.OffsetBytes ||
		existingPart.SizeBytes != part.SizeBytes {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(errors.New("immutable transfer part fields cannot be changed"))
	}
	if existingPart.Status == jobs.PartCompleted {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(errors.New("completed transfer part cannot be updated"))
	}
	if !jobs.CanTransitionPart(existingPart.Status, candidatePart.Status) {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(fmt.Errorf(
			"cannot transition transfer part from %s to %s",
			existingPart.Status,
			candidatePart.Status,
		))
	}
	if err := validatePartAttemptTransition(existingPart, candidatePart); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if candidatePart.UpdatedAt.Before(existingPart.UpdatedAt) {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(errors.New("transfer part update time cannot move backwards"))
	}

	changes, err := s.execChangesLocked(
		ctx,
		`UPDATE transfer_parts SET
			status = ?, etag = ?, checksum_algorithm = ?, checksum_value = ?,
			attempts = ?, last_error = ?, updated_at = ?, revision = ?
		 WHERE job_id = ? AND part_number = ? AND revision = ?`,
		string(candidatePart.Status),
		candidatePart.ETag,
		candidatePart.ChecksumAlgorithm,
		candidatePart.ChecksumValue,
		candidatePart.Attempts,
		candidatePart.LastError,
		formatTime(candidatePart.UpdatedAt),
		candidatePart.Revision,
		string(candidatePart.JobID),
		candidatePart.Number,
		expectedPartRevision,
	)
	if err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if changes == 0 {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(jobs.ErrConflict)
	}

	persistedJob, err := s.findJobByIDLocked(ctx, part.JobID)
	if err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if persistedJob.Revision != expectedJobRevision {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(jobs.ErrConflict)
	}
	if persistedJob.Status.IsTerminal() {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(errors.New("cannot update parts for a terminal job"))
	}
	if candidatePart.UpdatedAt.Before(persistedJob.UpdatedAt) {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(errors.New("transfer part update time cannot precede the persisted job update"))
	}
	progress, err := s.aggregateProgressLocked(ctx, part.JobID, persistedJob.Progress.TotalBytes)
	if err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	updatedJob := persistedJob
	if err := updatedJob.ApplyProgress(progress, candidatePart.UpdatedAt); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	updatedJob.Revision = expectedJobRevision + 1
	if err := s.updateJobLocked(ctx, updatedJob, expectedJobRevision); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	if err := s.execLocked(ctx, `COMMIT`); err != nil {
		return jobs.TransferPart{}, jobs.Job{}, s.rollbackLocked(err)
	}
	return candidatePart, updatedJob, nil
}

func (s *Store) findTransferPartLocked(
	ctx context.Context,
	jobID jobs.ID,
	partNumber int,
) (jobs.TransferPart, error) {
	stmt, err := s.prepare(
		`SELECT ` + transferPartColumns + ` FROM transfer_parts WHERE job_id = ? AND part_number = ?`,
	)
	if err != nil {
		return jobs.TransferPart{}, err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, []any{string(jobID), partNumber}); err != nil {
		return jobs.TransferPart{}, err
	}
	if err := ctx.Err(); err != nil {
		return jobs.TransferPart{}, err
	}
	rc := C.sqlite3_step(stmt)
	switch rc {
	case C.SQLITE_ROW:
		return scanTransferPart(stmt)
	case C.SQLITE_DONE:
		return jobs.TransferPart{}, jobs.ErrNotFound
	default:
		return jobs.TransferPart{}, fmt.Errorf("find transfer part: %s", s.sqliteError(rc))
	}
}

func (s *Store) aggregateProgressLocked(
	ctx context.Context,
	jobID jobs.ID,
	totalBytes int64,
) (jobs.Progress, error) {
	stmt, err := s.prepare(`SELECT
		COALESCE(SUM(CASE WHEN status = 'completed' THEN size_bytes ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0)
		FROM transfer_parts WHERE job_id = ?`)
	if err != nil {
		return jobs.Progress{}, err
	}
	defer C.sqlite3_finalize(stmt)
	if err := bindArgs(stmt, []any{string(jobID)}); err != nil {
		return jobs.Progress{}, err
	}
	if err := ctx.Err(); err != nil {
		return jobs.Progress{}, err
	}
	rc := C.sqlite3_step(stmt)
	if rc != C.SQLITE_ROW {
		return jobs.Progress{}, fmt.Errorf("aggregate transfer progress: %s", s.sqliteError(rc))
	}
	progress := jobs.Progress{
		TotalBytes:       totalBytes,
		TransferredBytes: columnInt64(stmt, 0),
		CompletedParts:   columnInt64(stmt, 1),
		FailedParts:      columnInt64(stmt, 2),
	}
	if err := progress.Validate(); err != nil {
		return jobs.Progress{}, fmt.Errorf("validate aggregate transfer progress: %w", err)
	}
	return progress, nil
}

func validateNewPlanParts(plan jobs.TransferPlan, parts []jobs.TransferPart) error {
	if len(parts) != plan.PartCount {
		return fmt.Errorf("transfer plan requires %d parts, got %d", plan.PartCount, len(parts))
	}
	var expectedOffset int64
	for index, part := range parts {
		if err := part.Validate(); err != nil {
			return fmt.Errorf("validate transfer part %d: %w", index+1, err)
		}
		if part.JobID != plan.JobID ||
			part.Number != index+1 ||
			part.Revision != 0 ||
			part.OffsetBytes != expectedOffset ||
			part.Status != jobs.PartPending ||
			!part.UpdatedAt.Equal(plan.CreatedAt) {
			return fmt.Errorf("transfer part %d does not match plan layout", index+1)
		}
		expectedOffset += part.SizeBytes
	}
	if expectedOffset != plan.TotalBytes {
		return fmt.Errorf("transfer parts cover %d bytes, expected %d", expectedOffset, plan.TotalBytes)
	}
	return nil
}

func validatePartAttemptTransition(existing jobs.TransferPart, candidate jobs.TransferPart) error {
	switch {
	case candidate.Status == jobs.PartRunning && existing.Status != jobs.PartRunning:
		if candidate.Attempts != existing.Attempts+1 {
			return errors.New("starting or retrying a part must increment attempts exactly once")
		}
	case candidate.Attempts != existing.Attempts:
		return errors.New("part attempts can only change when entering running state")
	}
	return nil
}

func samePlanImmutableFields(first jobs.TransferPlan, second jobs.TransferPlan) bool {
	return first.JobID == second.JobID &&
		first.Direction == second.Direction &&
		first.Source == second.Source &&
		first.Destination == second.Destination &&
		first.TotalBytes == second.TotalBytes &&
		first.PartSizeBytes == second.PartSizeBytes &&
		first.PartCount == second.PartCount &&
		first.TemporaryLocalPath == second.TemporaryLocalPath &&
		first.CreatedAt.Equal(second.CreatedAt)
}

func transferPlanArgs(plan jobs.TransferPlan) []any {
	args := []any{
		string(plan.JobID), plan.Revision, string(plan.Direction),
	}
	args = append(args, endpointIdentityArgs(plan.Source)...)
	args = append(args, endpointIdentityArgs(plan.Destination)...)
	return append(args,
		plan.TotalBytes,
		plan.PartSizeBytes,
		plan.PartCount,
		plan.MultipartUploadID,
		plan.TemporaryLocalPath,
		formatTime(plan.CreatedAt),
		formatTime(plan.UpdatedAt),
	)
}

func endpointIdentityArgs(identity jobs.EndpointIdentity) []any {
	return []any{
		string(identity.Location.Kind),
		identity.Location.Path,
		identity.Location.Bucket,
		identity.Location.Key,
		boolInt(identity.Exists),
		identity.SizeBytes,
		formatOptionalTime(identity.ModifiedAt),
		identity.ETag,
		identity.VersionID,
	}
}

func transferPartArgs(part jobs.TransferPart) []any {
	return []any{
		string(part.JobID),
		part.Number,
		part.Revision,
		part.OffsetBytes,
		part.SizeBytes,
		string(part.Status),
		part.ETag,
		part.ChecksumAlgorithm,
		part.ChecksumValue,
		part.Attempts,
		part.LastError,
		formatTime(part.UpdatedAt),
	}
}

func scanTransferPlan(stmt *C.sqlite3_stmt) (jobs.TransferPlan, error) {
	source, err := scanEndpointIdentity(stmt, 3)
	if err != nil {
		return jobs.TransferPlan{}, fmt.Errorf("scan source identity: %w", err)
	}
	destination, err := scanEndpointIdentity(stmt, 12)
	if err != nil {
		return jobs.TransferPlan{}, fmt.Errorf("scan destination identity: %w", err)
	}
	createdAt, err := parseTime(columnText(stmt, 26))
	if err != nil {
		return jobs.TransferPlan{}, fmt.Errorf("parse transfer plan created_at: %w", err)
	}
	updatedAt, err := parseTime(columnText(stmt, 27))
	if err != nil {
		return jobs.TransferPlan{}, fmt.Errorf("parse transfer plan updated_at: %w", err)
	}
	plan := jobs.TransferPlan{
		JobID:              jobs.ID(columnText(stmt, 0)),
		Revision:           columnInt64(stmt, 1),
		Direction:          jobs.Direction(columnText(stmt, 2)),
		Source:             source,
		Destination:        destination,
		TotalBytes:         columnInt64(stmt, 21),
		PartSizeBytes:      columnInt64(stmt, 22),
		PartCount:          int(columnInt64(stmt, 23)),
		MultipartUploadID:  columnText(stmt, 24),
		TemporaryLocalPath: columnText(stmt, 25),
		CreatedAt:          createdAt,
		UpdatedAt:          updatedAt,
	}
	if err := plan.Validate(); err != nil {
		return jobs.TransferPlan{}, fmt.Errorf("stored transfer plan is invalid: %w", err)
	}
	return plan, nil
}

func scanEndpointIdentity(stmt *C.sqlite3_stmt, start int) (jobs.EndpointIdentity, error) {
	modifiedAt, err := parseOptionalTime(columnText(stmt, start+6))
	if err != nil {
		return jobs.EndpointIdentity{}, err
	}
	identity := jobs.EndpointIdentity{
		Location: jobs.Location{
			Kind:   jobs.LocationKind(columnText(stmt, start)),
			Path:   columnText(stmt, start+1),
			Bucket: columnText(stmt, start+2),
			Key:    columnText(stmt, start+3),
		},
		Exists:     columnInt64(stmt, start+4) != 0,
		SizeBytes:  columnInt64(stmt, start+5),
		ModifiedAt: modifiedAt,
		ETag:       columnText(stmt, start+7),
		VersionID:  columnText(stmt, start+8),
	}
	if err := identity.Validate(); err != nil {
		return jobs.EndpointIdentity{}, err
	}
	return identity, nil
}

func scanTransferPart(stmt *C.sqlite3_stmt) (jobs.TransferPart, error) {
	updatedAt, err := parseTime(columnText(stmt, 11))
	if err != nil {
		return jobs.TransferPart{}, fmt.Errorf("parse transfer part updated_at: %w", err)
	}
	part := jobs.TransferPart{
		JobID:             jobs.ID(columnText(stmt, 0)),
		Number:            int(columnInt64(stmt, 1)),
		Revision:          columnInt64(stmt, 2),
		OffsetBytes:       columnInt64(stmt, 3),
		SizeBytes:         columnInt64(stmt, 4),
		Status:            jobs.PartStatus(columnText(stmt, 5)),
		ETag:              columnText(stmt, 6),
		ChecksumAlgorithm: columnText(stmt, 7),
		ChecksumValue:     columnText(stmt, 8),
		Attempts:          int(columnInt64(stmt, 9)),
		LastError:         columnText(stmt, 10),
		UpdatedAt:         updatedAt,
	}
	if err := part.Validate(); err != nil {
		return jobs.TransferPart{}, fmt.Errorf("stored transfer part is invalid: %w", err)
	}
	return part, nil
}

func boolInt(value bool) int64 {
	if value {
		return 1
	}
	return 0
}
