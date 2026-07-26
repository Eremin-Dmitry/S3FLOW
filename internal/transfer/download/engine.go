package download

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
	transferretry "github.com/Eremin-Dmitry/s3flow/internal/transfer/retry"
)

const defaultBufferSize = 128 * 1024

var errAlreadyCompleted = errors.New("download job is already completed")

type RetryPolicy = transferretry.Policy
type SleepFunc = transferretry.SleepFunc
type JitterFunc = transferretry.JitterFunc

func DefaultRetryPolicy() RetryPolicy {
	return transferretry.DefaultPolicy()
}

type Options struct {
	Concurrency         int
	ChecksumAlgorithm   objectstore.ChecksumAlgorithm
	Retry               RetryPolicy
	BufferSize          int
	Now                 func() time.Time
	Adaptive            adaptive.Tuning
	OnConcurrencyChange func(adaptive.Snapshot)
}

func DefaultOptions() Options {
	return Options{
		ChecksumAlgorithm: objectstore.ChecksumSHA256,
		Retry:             DefaultRetryPolicy(),
		BufferSize:        defaultBufferSize,
		Now:               time.Now,
		Adaptive:          adaptive.DefaultTuning(),
	}
}

func (o Options) normalized() (Options, error) {
	defaults := DefaultOptions()
	if o.Concurrency < 0 {
		return Options{}, errors.New("download concurrency cannot be negative")
	}
	if o.ChecksumAlgorithm == objectstore.ChecksumNone {
		o.ChecksumAlgorithm = defaults.ChecksumAlgorithm
	}
	if err := o.ChecksumAlgorithm.Validate(); err != nil {
		return Options{}, err
	}
	normalizedRetry, err := transferretry.Normalize(o.Retry)
	if err != nil {
		return Options{}, err
	}
	o.Retry = normalizedRetry
	if o.BufferSize == 0 {
		o.BufferSize = defaults.BufferSize
	}
	if o.BufferSize < 1 {
		return Options{}, errors.New("download buffer size must be positive")
	}
	if o.Now == nil {
		o.Now = defaults.Now
	}
	normalizedAdaptive, err := adaptive.NormalizeTuning(o.Adaptive)
	if err != nil {
		return Options{}, err
	}
	o.Adaptive = normalizedAdaptive
	return o, nil
}

type Engine struct {
	repository jobs.Repository
	backend    objectstore.Backend
	options    Options
}

func New(repository jobs.Repository, backend objectstore.Backend, options Options) (*Engine, error) {
	if nilInterface(repository) {
		return nil, errors.New("download repository is nil")
	}
	if nilInterface(backend) {
		return nil, errors.New("download object store backend is nil")
	}
	normalized, err := options.normalized()
	if err != nil {
		return nil, err
	}
	return &Engine{
		repository: repository,
		backend:    backend,
		options:    normalized,
	}, nil
}

// Execute downloads the persisted plan associated with lease.JobID. Lease
// renewal remains the caller's responsibility.
func (e *Engine) Execute(ctx context.Context, lease jobs.JobLease) error {
	if ctx == nil {
		return errors.New("download context is nil")
	}
	if err := lease.Validate(); err != nil {
		return err
	}
	execution, err := e.loadExecution(ctx, lease)
	if err != nil {
		if errors.Is(err, errAlreadyCompleted) {
			return nil
		}
		return err
	}
	defer func() {
		if execution.temporary != nil {
			_ = execution.temporary.Close()
		}
	}()

	err = execution.run(ctx)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}
	if errors.Is(err, jobs.ErrLeaseLost) || errors.Is(err, jobs.ErrConflict) {
		return err
	}
	failErr := execution.coordinator.failJob(ctx, err)
	return errors.Join(err, failErr)
}

// Cancel removes a regular temporary file and transitions the job to
// cancelled. The caller must stop active workers first.
func (e *Engine) Cancel(ctx context.Context, lease jobs.JobLease) error {
	if ctx == nil {
		return errors.New("download cancellation context is nil")
	}
	if err := lease.Validate(); err != nil {
		return err
	}
	if err := e.repository.CheckJobLease(ctx, lease, e.now()); err != nil {
		return err
	}
	job, err := e.repository.FindJobByID(ctx, lease.JobID)
	if err != nil {
		return err
	}
	plan, err := e.repository.FindTransferPlan(ctx, lease.JobID)
	if err != nil {
		return err
	}
	if plan.Direction != jobs.DirectionDownload {
		return errors.New("cannot cancel a non-download transfer with download engine")
	}
	if job.Status == jobs.StatusCompleted {
		return errors.New("completed download cannot be cancelled")
	}
	if err := removeTemporaryFile(plan.TemporaryLocalPath); err != nil {
		return err
	}
	if job.Status == jobs.StatusCancelled {
		return nil
	}
	now := e.now()
	if err := job.Cancel(now); err != nil {
		return err
	}
	operationTime := e.now()
	if operationTime.Before(job.UpdatedAt) {
		operationTime = job.UpdatedAt
	}
	_, err = e.repository.SaveLeasedJob(ctx, lease, job, job.Revision, operationTime)
	return err
}

type execution struct {
	engine      *Engine
	lease       jobs.JobLease
	job         jobs.Job
	plan        jobs.TransferPlan
	object      objectstore.Object
	source      objectstore.ObjectInfo
	temporary   *os.File
	coordinator *stateCoordinator
	controller  *adaptive.Controller
}

func (e *Engine) loadExecution(ctx context.Context, lease jobs.JobLease) (*execution, error) {
	job, err := e.repository.FindJobByID(ctx, lease.JobID)
	if err != nil {
		return nil, err
	}
	if job.Status == jobs.StatusCompleted {
		return nil, errAlreadyCompleted
	}
	if job.Status == jobs.StatusCancelled {
		return nil, errors.New("cancelled download cannot execute")
	}
	if job.Direction != jobs.DirectionDownload {
		return nil, errors.New("download engine requires a download job")
	}
	plan, err := e.repository.FindTransferPlan(ctx, job.ID)
	if err != nil {
		return nil, err
	}
	if plan.Direction != jobs.DirectionDownload || plan.JobID != job.ID {
		return nil, errors.New("download plan does not match the job")
	}
	parts, err := e.repository.ListTransferParts(ctx, job.ID)
	if err != nil {
		return nil, err
	}
	if err := validatePlanParts(plan, parts); err != nil {
		return nil, err
	}
	object := objectstore.NewObject(plan.Source.Location.Bucket, plan.Source.Location.Key)
	object.VersionID = plan.Source.VersionID
	return &execution{
		engine:      e,
		lease:       lease,
		job:         job,
		plan:        plan,
		object:      object,
		coordinator: newStateCoordinator(e, lease, job, parts),
	}, nil
}

func (x *execution) run(ctx context.Context) error {
	if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
		return err
	}
	source, err := x.headSource(ctx)
	if err != nil {
		return err
	}
	x.source = source

	destinationMatches, err := matchesDestinationIdentity(x.plan.Destination)
	if err != nil {
		return err
	}
	if !destinationMatches {
		recovered, recoverErr := x.isPromotedDestination()
		if recoverErr != nil {
			return errors.Join(ErrDestinationChanged, recoverErr)
		}
		if !recovered {
			return fmt.Errorf("%w: local destination no longer matches the plan", ErrDestinationChanged)
		}
		if err := x.coordinator.ensureRunning(ctx); err != nil {
			return err
		}
		return x.coordinator.completeJob(ctx)
	}
	if err := x.coordinator.ensureRunning(ctx); err != nil {
		return err
	}

	temporary, err := openTemporaryFile(x.plan)
	if err != nil {
		return err
	}
	x.temporary = temporary
	ready, err := x.prepareParts(ctx)
	if err != nil {
		return err
	}
	if err := x.downloadParts(ctx, ready); err != nil {
		return err
	}
	if err := x.temporary.Sync(); err != nil {
		return fmt.Errorf("sync downloaded data: %w", err)
	}
	if err := x.verifyFullObjectChecksum(x.temporary); err != nil {
		return err
	}
	if _, err := x.headSource(ctx); err != nil {
		return err
	}
	destinationMatches, err = matchesDestinationIdentity(x.plan.Destination)
	if err != nil {
		return err
	}
	if !destinationMatches {
		return fmt.Errorf("%w: local destination changed during download", ErrDestinationChanged)
	}
	if err := x.promote(ctx); err != nil {
		return err
	}
	return x.coordinator.completeJob(ctx)
}

func (x *execution) headSource(ctx context.Context) (objectstore.ObjectInfo, error) {
	var result objectstore.ObjectInfo
	err := x.engine.options.Retry.Do(ctx, func() error {
		var callErr error
		result, callErr = x.engine.backend.HeadObject(ctx, objectstore.HeadObjectRequest{Object: x.object})
		return callErr
	})
	if err != nil {
		if objectstore.ErrorHasKind(err, objectstore.ErrorNotFound) ||
			objectstore.ErrorHasKind(err, objectstore.ErrorConflict) {
			return objectstore.ObjectInfo{}, fmt.Errorf("%w: %v", ErrSourceChanged, err)
		}
		return objectstore.ObjectInfo{}, err
	}
	if err := result.Validate(); err != nil {
		return objectstore.ObjectInfo{}, fmt.Errorf("validate download source metadata: %w", err)
	}
	if result.Object.Bucket != x.object.Bucket ||
		result.Object.Key != x.object.Key ||
		result.Object.VersionID != x.plan.Source.VersionID ||
		result.ContentLength != x.plan.Source.SizeBytes ||
		result.ETag != x.plan.Source.ETag ||
		!result.LastModified.UTC().Equal(x.plan.Source.ModifiedAt.UTC()) {
		return objectstore.ObjectInfo{}, fmt.Errorf("%w: remote identity no longer matches the plan", ErrSourceChanged)
	}
	return result, nil
}

func (x *execution) prepareParts(ctx context.Context) ([]int, error) {
	for _, part := range x.coordinator.partsSnapshot() {
		switch part.Status {
		case jobs.PartCompleted:
			if part.ETag != x.plan.Source.ETag {
				return nil, fmt.Errorf("%w: completed part %d belongs to another source", ErrTemporaryFile, part.Number)
			}
			algorithm := objectstore.ChecksumAlgorithm(part.ChecksumAlgorithm)
			expected := objectstore.Checksum{Algorithm: algorithm, Value: part.ChecksumValue}
			if err := expected.Validate(); err != nil {
				return nil, fmt.Errorf("%w: invalid checksum for completed part %d", ErrTemporaryFile, part.Number)
			}
			actual, err := checksumFileRange(
				x.temporary,
				part.OffsetBytes,
				part.SizeBytes,
				algorithm,
			)
			if err == nil && actual == expected {
				continue
			}
			if err := x.repairCompletedPart(ctx, part, expected); err != nil {
				return nil, err
			}
		case jobs.PartRunning:
			if _, err := x.coordinator.failPart(
				ctx,
				part.Number,
				"previous download attempt was interrupted before durable completion",
			); err != nil {
				return nil, err
			}
		}
	}

	ready := make([]int, 0)
	for _, part := range x.coordinator.partsSnapshot() {
		if part.Status == jobs.PartPending || part.Status == jobs.PartFailed {
			ready = append(ready, part.Number)
		}
	}
	return ready, nil
}

func (x *execution) repairCompletedPart(
	ctx context.Context,
	part jobs.TransferPart,
	expected objectstore.Checksum,
) error {
	for attempt := 1; ; attempt++ {
		if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
			return err
		}
		actual, err := x.fetchPart(ctx, part, expected.Algorithm)
		if err == nil && actual == expected {
			return nil
		}
		if err == nil {
			err = fmt.Errorf("%w: repaired part %d differs from its durable checksum", ErrChecksumMismatch, part.Number)
		}
		if attempt >= x.engine.options.Retry.MaxAttempts || !retryableDownload(err) {
			return err
		}
		if err := x.engine.options.Retry.Wait(ctx, attempt); err != nil {
			return err
		}
	}
}

func (x *execution) downloadParts(ctx context.Context, partNumbers []int) error {
	if len(partNumbers) == 0 {
		return nil
	}
	job := x.coordinator.jobSnapshot()
	controller, err := x.engine.newConcurrencyController(job)
	if err != nil {
		return err
	}
	x.controller = controller
	parts := x.coordinator.partsSnapshot()
	sizeByNumber := make(map[int]int64, len(parts))
	for _, part := range parts {
		sizeByNumber[part.Number] = part.SizeBytes
	}
	tasks := make([]adaptive.Task, 0, len(partNumbers))
	for _, number := range partNumbers {
		tasks = append(tasks, adaptive.Task{
			ID:        number,
			SizeBytes: sizeByNumber[number],
		})
	}
	return adaptive.Run(
		ctx,
		tasks,
		controller,
		func(taskCtx context.Context, task adaptive.Task) error {
			return x.downloadPart(taskCtx, task.ID)
		},
	)
}

func (x *execution) downloadPart(ctx context.Context, partNumber int) error {
	for attempt := 1; ; attempt++ {
		part, err := x.coordinator.startPart(ctx, partNumber)
		if err != nil {
			return err
		}
		checksum, downloadErr := x.fetchPart(
			ctx,
			part,
			x.engine.options.ChecksumAlgorithm,
		)
		if downloadErr == nil {
			_, err := x.coordinator.completePart(
				ctx,
				part.Number,
				x.plan.Source.ETag,
				checksum,
			)
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		isRetryable := retryableDownload(downloadErr)
		x.controller.ObserveFailure(isRetryable)
		if _, err := x.coordinator.failPart(
			ctx,
			part.Number,
			failureReason(downloadErr),
		); err != nil {
			return errors.Join(downloadErr, err)
		}
		if objectstore.ErrorHasKind(downloadErr, objectstore.ErrorNotFound) ||
			objectstore.ErrorHasKind(downloadErr, objectstore.ErrorConflict) {
			return fmt.Errorf("%w: ranged read failed: %v", ErrSourceChanged, downloadErr)
		}
		if attempt >= x.engine.options.Retry.MaxAttempts || !isRetryable {
			return downloadErr
		}
		if err := x.engine.options.Retry.Wait(ctx, attempt); err != nil {
			return err
		}
	}
}

type rangeReadError struct {
	err error
}

func (e *rangeReadError) Error() string {
	return fmt.Sprintf("read download range: %v", e.err)
}

func (e *rangeReadError) Unwrap() error {
	return e.err
}

func (x *execution) fetchPart(
	ctx context.Context,
	part jobs.TransferPart,
	algorithm objectstore.ChecksumAlgorithm,
) (objectstore.Checksum, error) {
	value, err := newChecksumHash(algorithm)
	if err != nil {
		return objectstore.Checksum{}, err
	}
	if part.SizeBytes == 0 {
		return encodedChecksum(algorithm, value), nil
	}
	body, err := x.engine.backend.GetObjectRange(ctx, objectstore.GetObjectRangeRequest{
		Object: x.object,
		Range: objectstore.ByteRange{
			Start:        part.OffsetBytes,
			EndInclusive: part.OffsetBytes + part.SizeBytes - 1,
		},
		IfMatch: x.plan.Source.ETag,
	})
	if err != nil {
		return objectstore.Checksum{}, err
	}
	checksum, readErr := x.copyRange(ctx, body, part, algorithm, value)
	closeErr := body.Close()
	if readErr != nil {
		return objectstore.Checksum{}, errors.Join(readErr, closeErr)
	}
	if closeErr != nil {
		return objectstore.Checksum{}, &rangeReadError{err: closeErr}
	}
	return checksum, nil
}

func (x *execution) copyRange(
	ctx context.Context,
	body io.Reader,
	part jobs.TransferPart,
	algorithm objectstore.ChecksumAlgorithm,
	value hash.Hash,
) (objectstore.Checksum, error) {
	buffer := make([]byte, x.engine.options.BufferSize)
	remaining := part.SizeBytes
	offset := part.OffsetBytes
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return objectstore.Checksum{}, err
		}
		readSize := len(buffer)
		if int64(readSize) > remaining {
			readSize = int(remaining)
		}
		count, readErr := body.Read(buffer[:readSize])
		if count > 0 {
			written, writeErr := x.temporary.WriteAt(buffer[:count], offset)
			if writeErr != nil {
				return objectstore.Checksum{}, fmt.Errorf("write download temporary file: %w", writeErr)
			}
			if written != count {
				return objectstore.Checksum{}, io.ErrShortWrite
			}
			if value != nil {
				if _, hashErr := value.Write(buffer[:count]); hashErr != nil {
					return objectstore.Checksum{}, hashErr
				}
			}
			offset += int64(count)
			remaining -= int64(count)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) && remaining == 0 {
				break
			}
			return objectstore.Checksum{}, &rangeReadError{err: readErr}
		}
		if count == 0 {
			return objectstore.Checksum{}, &rangeReadError{err: io.ErrNoProgress}
		}
	}
	var extra [1]byte
	for {
		if err := ctx.Err(); err != nil {
			return objectstore.Checksum{}, err
		}
		count, readErr := body.Read(extra[:])
		if count > 0 {
			return objectstore.Checksum{}, &rangeReadError{
				err: errors.New("object store returned more bytes than requested"),
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return objectstore.Checksum{}, &rangeReadError{err: readErr}
		}
		if count == 0 {
			return objectstore.Checksum{}, &rangeReadError{err: io.ErrNoProgress}
		}
	}
	return encodedChecksum(algorithm, value), nil
}

func (x *execution) verifyFullObjectChecksum(file *os.File) error {
	if x.source.ChecksumType != objectstore.ChecksumTypeFullObject ||
		x.source.Checksum.Algorithm == objectstore.ChecksumNone {
		return nil
	}
	actual, err := checksumFileRange(
		file,
		0,
		x.plan.TotalBytes,
		x.source.Checksum.Algorithm,
	)
	if err != nil {
		return err
	}
	if actual != x.source.Checksum {
		return fmt.Errorf("%w: source=%+v downloaded=%+v", ErrChecksumMismatch, x.source.Checksum, actual)
	}
	return nil
}

func (x *execution) isPromotedDestination() (bool, error) {
	parts := x.coordinator.partsSnapshot()
	for _, part := range parts {
		if part.Status != jobs.PartCompleted {
			return false, nil
		}
	}
	file, err := openVerifiedRegularFile(x.plan.Destination.Location.Path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	if info.Size() != x.plan.TotalBytes {
		return false, nil
	}
	for _, part := range parts {
		algorithm := objectstore.ChecksumAlgorithm(part.ChecksumAlgorithm)
		actual, err := checksumFileRange(file, part.OffsetBytes, part.SizeBytes, algorithm)
		if err != nil {
			return false, err
		}
		expected := objectstore.Checksum{Algorithm: algorithm, Value: part.ChecksumValue}
		if actual != expected {
			return false, nil
		}
	}
	if err := x.verifyFullObjectChecksum(file); err != nil {
		return false, nil
	}
	return true, nil
}

func (x *execution) promote(ctx context.Context) error {
	if err := x.temporary.Sync(); err != nil {
		return fmt.Errorf("sync temporary file before promotion: %w", err)
	}
	if err := verifyTemporaryPath(x.temporary, x.plan.TemporaryLocalPath); err != nil {
		return err
	}
	if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
		return err
	}
	if err := x.temporary.Close(); err != nil {
		return fmt.Errorf("close temporary file before promotion: %w", err)
	}
	x.temporary = nil
	if err := os.Rename(
		x.plan.TemporaryLocalPath,
		x.plan.Destination.Location.Path,
	); err != nil {
		return fmt.Errorf("atomically promote downloaded file: %w", err)
	}
	return syncDirectory(x.plan.Destination.Location.Path)
}

type stateCoordinator struct {
	engine *Engine
	lease  jobs.JobLease

	mu    sync.Mutex
	job   jobs.Job
	parts map[int]jobs.TransferPart
}

func newStateCoordinator(
	engine *Engine,
	lease jobs.JobLease,
	job jobs.Job,
	parts []jobs.TransferPart,
) *stateCoordinator {
	byNumber := make(map[int]jobs.TransferPart, len(parts))
	for _, part := range parts {
		byNumber[part.Number] = part
	}
	return &stateCoordinator{
		engine: engine,
		lease:  lease,
		job:    job,
		parts:  byNumber,
	}
}

func (c *stateCoordinator) ensureRunning(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.engine.repository.CheckJobLease(ctx, c.lease, c.engine.now()); err != nil {
		return err
	}
	save := func() error {
		operationTime := c.engine.now()
		if operationTime.Before(c.job.UpdatedAt) {
			operationTime = c.job.UpdatedAt
		}
		persisted, err := c.engine.repository.SaveLeasedJob(
			ctx,
			c.lease,
			c.job,
			c.job.Revision,
			operationTime,
		)
		if err != nil {
			return err
		}
		c.job = persisted
		return nil
	}
	now := c.engine.now()
	switch c.job.Status {
	case jobs.StatusPending:
		if err := c.job.Start(now); err != nil {
			return err
		}
		return save()
	case jobs.StatusPaused:
		if err := c.job.Resume(now); err != nil {
			return err
		}
		return save()
	case jobs.StatusRecovering:
		if err := c.job.Start(now); err != nil {
			return err
		}
		return save()
	case jobs.StatusFailed:
		if err := c.job.MarkRecovering(now); err != nil {
			return err
		}
		if err := save(); err != nil {
			return err
		}
		now = c.engine.now()
		if err := c.job.Start(now); err != nil {
			return err
		}
		return save()
	case jobs.StatusRunning:
		return nil
	default:
		return fmt.Errorf("download job cannot execute in status %s", c.job.Status)
	}
}

func (c *stateCoordinator) startPart(ctx context.Context, number int) (jobs.TransferPart, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	part, ok := c.parts[number]
	if !ok {
		return jobs.TransferPart{}, jobs.ErrNotFound
	}
	if part.Status != jobs.PartPending && part.Status != jobs.PartFailed {
		return jobs.TransferPart{}, fmt.Errorf("cannot start download part %d from status %s", number, part.Status)
	}
	part.Status = jobs.PartRunning
	part.Attempts++
	part.ETag = ""
	part.ChecksumAlgorithm = ""
	part.ChecksumValue = ""
	part.LastError = ""
	part.UpdatedAt = c.engine.now()
	return c.savePartLocked(ctx, part)
}

func (c *stateCoordinator) failPart(
	ctx context.Context,
	number int,
	reason string,
) (jobs.TransferPart, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	part, ok := c.parts[number]
	if !ok {
		return jobs.TransferPart{}, jobs.ErrNotFound
	}
	if part.Status != jobs.PartRunning {
		return jobs.TransferPart{}, fmt.Errorf("cannot fail download part %d from status %s", number, part.Status)
	}
	part.Status = jobs.PartFailed
	part.ETag = ""
	part.ChecksumAlgorithm = ""
	part.ChecksumValue = ""
	part.LastError = failureReason(errors.New(reason))
	part.UpdatedAt = c.engine.now()
	return c.savePartLocked(ctx, part)
}

func (c *stateCoordinator) completePart(
	ctx context.Context,
	number int,
	etag string,
	checksum objectstore.Checksum,
) (jobs.TransferPart, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	part, ok := c.parts[number]
	if !ok {
		return jobs.TransferPart{}, jobs.ErrNotFound
	}
	if part.Status != jobs.PartRunning {
		return jobs.TransferPart{}, fmt.Errorf("cannot complete download part %d from status %s", number, part.Status)
	}
	part.Status = jobs.PartCompleted
	part.ETag = strings.TrimSpace(etag)
	part.ChecksumAlgorithm = string(checksum.Algorithm)
	part.ChecksumValue = checksum.Value
	part.LastError = ""
	part.UpdatedAt = c.engine.now()
	return c.savePartLocked(ctx, part)
}

func (c *stateCoordinator) savePartLocked(
	ctx context.Context,
	part jobs.TransferPart,
) (jobs.TransferPart, error) {
	now := c.engine.now()
	if part.UpdatedAt.After(now) {
		now = part.UpdatedAt
	}
	persistedPart, persistedJob, err := c.engine.repository.SaveTransferPart(
		ctx,
		c.lease,
		part,
		part.Revision,
		c.job.Revision,
		now,
	)
	if err != nil {
		return jobs.TransferPart{}, err
	}
	c.parts[part.Number] = persistedPart
	c.job = persistedJob
	return persistedPart, nil
}

func (c *stateCoordinator) completeJob(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.job.Status == jobs.StatusCompleted {
		return nil
	}
	now := c.engine.now()
	if err := c.job.Complete(now); err != nil {
		return err
	}
	operationTime := c.engine.now()
	if operationTime.Before(c.job.UpdatedAt) {
		operationTime = c.job.UpdatedAt
	}
	persisted, err := c.engine.repository.SaveLeasedJob(
		ctx,
		c.lease,
		c.job,
		c.job.Revision,
		operationTime,
	)
	if err != nil {
		return err
	}
	c.job = persisted
	return nil
}

func (c *stateCoordinator) failJob(ctx context.Context, cause error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.job.Status == jobs.StatusFailed || c.job.Status.IsTerminal() {
		return nil
	}
	now := c.engine.now()
	if err := c.job.Fail(now, failureReason(cause)); err != nil {
		return err
	}
	operationTime := c.engine.now()
	if operationTime.Before(c.job.UpdatedAt) {
		operationTime = c.job.UpdatedAt
	}
	persisted, err := c.engine.repository.SaveLeasedJob(
		ctx,
		c.lease,
		c.job,
		c.job.Revision,
		operationTime,
	)
	if err != nil {
		return err
	}
	c.job = persisted
	return nil
}

func (c *stateCoordinator) partsSnapshot() []jobs.TransferPart {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([]jobs.TransferPart, 0, len(c.parts))
	for _, part := range c.parts {
		result = append(result, part)
	}
	sort.Slice(result, func(i int, j int) bool {
		return result[i].Number < result[j].Number
	})
	return result
}

func (c *stateCoordinator) jobSnapshot() jobs.Job {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.job
}

func (e *Engine) newConcurrencyController(job jobs.Job) (*adaptive.Controller, error) {
	minimum := job.Policy.MinConcurrency
	initial := job.Policy.InitialConcurrency
	maximum := job.Policy.MaxConcurrency
	if e.options.Concurrency > 0 {
		fixed := e.options.Concurrency
		if fixed > maximum {
			fixed = maximum
		}
		if fixed < 1 {
			fixed = 1
		}
		minimum = fixed
		initial = fixed
		maximum = fixed
	}
	return adaptive.New(adaptive.Config{
		TransferID: string(job.ID),
		Min:        minimum,
		Initial:    initial,
		Max:        maximum,
		Tuning:     e.options.Adaptive,
		Observer:   e.options.OnConcurrencyChange,
		Now:        e.options.Now,
	})
}

func (e *Engine) now() time.Time {
	return e.options.Now().UTC()
}

func validatePlanParts(plan jobs.TransferPlan, parts []jobs.TransferPart) error {
	if len(parts) != plan.PartCount {
		return fmt.Errorf("download plan requires %d parts, got %d", plan.PartCount, len(parts))
	}
	var offset int64
	for index, part := range parts {
		if err := part.Validate(); err != nil {
			return err
		}
		if part.JobID != plan.JobID ||
			part.Number != index+1 ||
			part.OffsetBytes != offset ||
			part.Revision <= 0 {
			return fmt.Errorf("download part %d does not match the durable plan", index+1)
		}
		offset += part.SizeBytes
	}
	if offset != plan.TotalBytes {
		return errors.New("download parts do not cover the complete source")
	}
	return nil
}

func matchesDestinationIdentity(identity jobs.EndpointIdentity) (bool, error) {
	info, err := os.Lstat(identity.Location.Path)
	if errors.Is(err, os.ErrNotExist) {
		return !identity.Exists, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect download destination: %w", err)
	}
	if !identity.Exists || !info.Mode().IsRegular() {
		return false, nil
	}
	return info.Size() == identity.SizeBytes &&
		info.ModTime().UTC().Equal(identity.ModifiedAt.UTC()), nil
}

func openVerifiedRegularFile(path string) (*os.File, error) {
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !pathInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: path %q is not a regular file", ErrDestinationChanged, path)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !os.SameFile(pathInfo, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("%w: path changed while it was opened", ErrDestinationChanged)
	}
	return file, nil
}

func removeTemporaryFile(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect download temporary file for cancellation: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: refusing to remove non-regular temporary path", ErrTemporaryFile)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove download temporary file: %w", err)
	}
	return nil
}

func retryableDownload(err error) bool {
	var readErr *rangeReadError
	return errors.As(err, &readErr) ||
		errors.Is(err, ErrChecksumMismatch) ||
		transferretry.Retryable(err)
}

func failureReason(err error) string {
	if err == nil {
		return "download failed"
	}
	var backendErr *objectstore.BackendError
	var reason string
	if errors.As(err, &backendErr) {
		operation := strings.TrimSpace(backendErr.Operation)
		if operation == "" {
			operation = "request"
		}
		classification := string(backendErr.Kind)
		if code := strings.TrimSpace(backendErr.Code); code != "" {
			classification += "/" + code
		}
		reason = fmt.Sprintf("object store %s failed (%s)", operation, classification)
	} else {
		reason = err.Error()
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "download failed"
	}
	if len(reason) > 1024 {
		reason = reason[:1024]
	}
	return reason
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
