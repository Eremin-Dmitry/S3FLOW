package upload

import (
	"context"
	"errors"
	"fmt"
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
)

const (
	MetadataJobID        = "s3flow-job-id"
	MetadataSourceSHA256 = "s3flow-source-sha256"

	defaultCleanupTimeout = 30 * time.Second
)

var errAlreadyCompleted = errors.New("upload job is already completed")

type Options struct {
	Concurrency         int
	ChecksumAlgorithm   objectstore.ChecksumAlgorithm
	Retry               RetryPolicy
	Encryption          objectstore.Encryption
	Metadata            map[string]string
	ContentType         string
	ContentDisposition  string
	Now                 func() time.Time
	CleanupTimeout      time.Duration
	Adaptive            adaptive.Tuning
	OnConcurrencyChange func(adaptive.Snapshot)
}

func DefaultOptions() Options {
	return Options{
		ChecksumAlgorithm: objectstore.ChecksumSHA256,
		Retry:             DefaultRetryPolicy(),
		Now:               time.Now,
		CleanupTimeout:    defaultCleanupTimeout,
		Adaptive:          adaptive.DefaultTuning(),
	}
}

func (o Options) normalized() (Options, error) {
	defaults := DefaultOptions()
	if o.Concurrency < 0 {
		return Options{}, errors.New("upload concurrency cannot be negative")
	}
	if o.ChecksumAlgorithm == objectstore.ChecksumNone {
		o.ChecksumAlgorithm = defaults.ChecksumAlgorithm
	}
	if err := o.ChecksumAlgorithm.Validate(); err != nil {
		return Options{}, err
	}
	normalizedRetry, err := normalizeRetryPolicy(o.Retry)
	if err != nil {
		return Options{}, err
	}
	o.Retry = normalizedRetry
	if err := o.Encryption.Validate(); err != nil {
		return Options{}, err
	}
	if o.Now == nil {
		o.Now = defaults.Now
	}
	if o.CleanupTimeout == 0 {
		o.CleanupTimeout = defaults.CleanupTimeout
	}
	if o.CleanupTimeout < 0 {
		return Options{}, errors.New("upload cleanup timeout cannot be negative")
	}
	normalizedAdaptive, err := adaptive.NormalizeTuning(o.Adaptive)
	if err != nil {
		return Options{}, err
	}
	o.Adaptive = normalizedAdaptive
	for key := range o.Metadata {
		normalizedKey := strings.ToLower(strings.TrimSpace(key))
		if normalizedKey == MetadataJobID || normalizedKey == MetadataSourceSHA256 {
			return Options{}, fmt.Errorf("upload metadata key %q is reserved", key)
		}
	}
	o.Metadata = cloneMetadata(o.Metadata)
	return o, nil
}

type Engine struct {
	repository jobs.Repository
	backend    objectstore.Backend
	options    Options
}

func New(repository jobs.Repository, backend objectstore.Backend, options Options) (*Engine, error) {
	if nilInterface(repository) {
		return nil, errors.New("upload repository is nil")
	}
	if nilInterface(backend) {
		return nil, errors.New("upload object store backend is nil")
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

// Execute uploads the persisted plan associated with lease.JobID. Lease
// renewal remains the caller's responsibility; every durable part mutation is
// fenced by the supplied lease token.
func (e *Engine) Execute(ctx context.Context, lease jobs.JobLease) error {
	if ctx == nil {
		return errors.New("upload context is nil")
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
		if execution.source != nil {
			_ = execution.source.Close()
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

	var cleanupErr error
	if consistencyFailure(err) && execution.plan.MultipartUploadID != "" {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.options.CleanupTimeout)
		cleanupErr = execution.abortMultipart(cleanupCtx, true)
		cancel()
	}
	failErr := execution.coordinator.failJob(ctx, err)
	return errors.Join(err, cleanupErr, failErr)
}

// Cancel aborts a known multipart upload, clears its durable upload ID and
// transitions the job to cancelled. The caller must first stop active workers.
func (e *Engine) Cancel(ctx context.Context, lease jobs.JobLease) error {
	if ctx == nil {
		return errors.New("upload cancellation context is nil")
	}
	if err := lease.Validate(); err != nil {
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
	if plan.Direction != jobs.DirectionUpload {
		return errors.New("cannot cancel a non-upload transfer with upload engine")
	}
	if err := e.repository.CheckJobLease(ctx, lease, e.now()); err != nil {
		return err
	}
	if job.Status == jobs.StatusCompleted {
		return errors.New("completed upload cannot be cancelled")
	}

	execution := &execution{
		engine: e,
		lease:  lease,
		job:    job,
		plan:   plan,
		object: objectstore.NewObject(plan.Destination.Location.Bucket, plan.Destination.Location.Key),
	}
	if plan.MultipartUploadID != "" {
		if err := execution.abortMultipart(ctx, true); err != nil {
			return err
		}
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
	source      *os.File
	object      objectstore.Object
	digests     sourceDigests
	metadata    map[string]string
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
		return nil, errors.New("cancelled upload cannot execute")
	}
	if job.Direction != jobs.DirectionUpload {
		return nil, errors.New("upload engine requires an upload job")
	}
	plan, err := e.repository.FindTransferPlan(ctx, job.ID)
	if err != nil {
		return nil, err
	}
	if plan.Direction != jobs.DirectionUpload || plan.JobID != job.ID {
		return nil, errors.New("upload plan does not match the job")
	}
	parts, err := e.repository.ListTransferParts(ctx, job.ID)
	if err != nil {
		return nil, err
	}
	if err := validatePlanParts(plan, parts); err != nil {
		return nil, err
	}

	coordinator := newStateCoordinator(e, lease, job, parts)
	return &execution{
		engine:      e,
		lease:       lease,
		job:         job,
		plan:        plan,
		object:      objectstore.NewObject(plan.Destination.Location.Bucket, plan.Destination.Location.Key),
		coordinator: coordinator,
	}, nil
}

func (x *execution) run(ctx context.Context) error {
	if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
		return err
	}
	if err := x.prepareSource(); err != nil {
		return err
	}
	if err := x.coordinator.ensureRunning(ctx); err != nil {
		return err
	}

	exists, remote, err := x.headDestination(ctx)
	if err != nil {
		return err
	}
	if exists && x.isOwnCompletedObject(remote) {
		if err := x.reconcileCompletedObject(ctx, remote); err != nil {
			return err
		}
		if err := verifySourceIdentity(x.source, x.plan.Source); err != nil {
			return err
		}
		return x.coordinator.completeJob(ctx)
	}
	if err := validateDestinationIdentity(exists, remote, x.plan.Destination); err != nil {
		return err
	}

	if x.plan.PartCount == 1 && x.plan.MultipartUploadID == "" {
		if err := x.uploadSingle(ctx); err != nil {
			return err
		}
	} else {
		if err := x.uploadMultipart(ctx); err != nil {
			return err
		}
	}
	if err := verifySourceIdentity(x.source, x.plan.Source); err != nil {
		return err
	}
	return x.coordinator.completeJob(ctx)
}

func (x *execution) prepareSource() error {
	source, err := os.Open(x.plan.Source.Location.Path)
	if err != nil {
		return fmt.Errorf("open upload source: %w", err)
	}
	x.source = source
	if err := verifySourceIdentity(source, x.plan.Source); err != nil {
		return err
	}
	digests, err := calculateSourceDigests(
		source,
		x.coordinator.partsSnapshot(),
		x.engine.options.ChecksumAlgorithm,
	)
	if err != nil {
		return fmt.Errorf("calculate upload checksums: %w", err)
	}
	if err := verifySourceIdentity(source, x.plan.Source); err != nil {
		return err
	}
	x.digests = digests
	x.metadata = cloneMetadata(x.engine.options.Metadata)
	if x.metadata == nil {
		x.metadata = make(map[string]string, 2)
	}
	x.metadata[MetadataJobID] = string(x.job.ID)
	x.metadata[MetadataSourceSHA256] = digests.fullSHA256
	return nil
}

func (x *execution) uploadSingle(ctx context.Context) error {
	part, ok := x.coordinator.part(1)
	if !ok {
		return fmt.Errorf("%w: single upload part is missing", ErrRemoteState)
	}
	if part.Status == jobs.PartCompleted {
		return fmt.Errorf("%w: completed single part has no matching destination object", ErrRemoteState)
	}
	if part.Status == jobs.PartRunning {
		if _, err := x.coordinator.failPart(ctx, part.Number, "previous upload attempt was interrupted"); err != nil {
			return err
		}
	}
	checksum := x.digests.parts[part.Number]
	ifMatch, ifNoneMatch := writePreconditions(x.plan.Destination)

	for attempt := 1; ; attempt++ {
		current, err := x.coordinator.startPart(ctx, part.Number)
		if err != nil {
			return err
		}
		result, uploadErr := x.engine.backend.PutObject(ctx, objectstore.PutObjectRequest{
			Object:             x.object,
			Body:               io.NewSectionReader(x.source, current.OffsetBytes, current.SizeBytes),
			SizeBytes:          current.SizeBytes,
			ChecksumAlgorithm:  x.engine.options.ChecksumAlgorithm,
			Checksum:           checksum,
			IfMatch:            ifMatch,
			IfNoneMatch:        ifNoneMatch,
			Encryption:         x.engine.options.Encryption,
			Metadata:           x.metadata,
			ContentType:        x.engine.options.ContentType,
			ContentDisposition: x.engine.options.ContentDisposition,
		})
		if uploadErr == nil {
			if err := result.Validate(); err != nil {
				uploadErr = fmt.Errorf("validate put object result: %w", err)
			} else if err := validateReturnedChecksum(checksum, result.Checksum); err != nil {
				uploadErr = err
			}
		}
		if uploadErr == nil {
			_, err := x.coordinator.completePart(ctx, part.Number, result.ETag, checksum)
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := x.coordinator.failPart(ctx, part.Number, failureReason(uploadErr)); err != nil {
			return errors.Join(uploadErr, err)
		}
		if objectstore.ErrorHasKind(uploadErr, objectstore.ErrorConflict) {
			return fmt.Errorf("%w: conditional PutObject failed: %v", ErrDestinationChanged, uploadErr)
		}
		if attempt >= x.engine.options.Retry.MaxAttempts || !retryable(uploadErr) {
			return uploadErr
		}
		if err := x.engine.options.Retry.Wait(ctx, attempt); err != nil {
			return err
		}
	}
}

func (x *execution) uploadMultipart(ctx context.Context) error {
	if x.plan.TotalBytes == 0 {
		return fmt.Errorf("%w: empty objects cannot use multipart upload", ErrRemoteState)
	}
	if err := x.ensureMultipartUpload(ctx); err != nil {
		return err
	}
	remote, err := x.listRemoteParts(ctx)
	if err != nil {
		if objectstore.ErrorHasKind(err, objectstore.ErrorNotFound) {
			if x.coordinator.hasCompletedParts() {
				return fmt.Errorf("%w: multipart upload disappeared after parts were committed", ErrRemoteState)
			}
			if err := x.createMultipartUpload(ctx); err != nil {
				return err
			}
			remote = nil
		} else {
			return err
		}
	}
	ready, err := x.reconcileMultipartParts(ctx, remote)
	if err != nil {
		return err
	}
	if err := x.uploadParts(ctx, ready); err != nil {
		return err
	}
	return x.completeMultipart(ctx)
}

func (x *execution) ensureMultipartUpload(ctx context.Context) error {
	if x.plan.MultipartUploadID != "" {
		return nil
	}
	return x.createMultipartUpload(ctx)
}

func (x *execution) createMultipartUpload(ctx context.Context) error {
	var result objectstore.CreateMultipartUploadResult
	err := x.engine.options.Retry.Do(ctx, func() error {
		if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
			return err
		}
		var callErr error
		result, callErr = x.engine.backend.CreateMultipartUpload(ctx, objectstore.CreateMultipartUploadRequest{
			Object:             x.object,
			ChecksumAlgorithm:  x.engine.options.ChecksumAlgorithm,
			Encryption:         x.engine.options.Encryption,
			Metadata:           x.metadata,
			ContentType:        x.engine.options.ContentType,
			ContentDisposition: x.engine.options.ContentDisposition,
		})
		return callErr
	})
	if err != nil {
		return err
	}
	if err := result.Validate(); err != nil {
		return fmt.Errorf("validate create multipart upload result: %w", err)
	}

	updated := x.plan
	updated.MultipartUploadID = result.UploadID
	now := x.engine.now()
	updated.UpdatedAt = now
	updated, err = x.engine.repository.UpdateTransferPlan(
		ctx,
		x.lease,
		updated,
		updated.Revision,
		now,
	)
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			x.engine.options.CleanupTimeout,
		)
		cleanupErr := x.abortRemoteID(cleanupCtx, result.UploadID)
		cancel()
		return errors.Join(err, cleanupErr)
	}
	x.plan = updated
	return nil
}

func (x *execution) listRemoteParts(ctx context.Context) ([]objectstore.MultipartPart, error) {
	var result objectstore.ListPartsResult
	err := x.engine.options.Retry.Do(ctx, func() error {
		var callErr error
		result, callErr = x.engine.backend.ListParts(ctx, objectstore.ListPartsRequest{
			Object:   x.object,
			UploadID: x.plan.MultipartUploadID,
		})
		return callErr
	})
	if err != nil {
		return nil, err
	}
	if err := result.Validate(); err != nil {
		return nil, fmt.Errorf("validate listed multipart parts: %w", err)
	}
	return result.Parts, nil
}

func (x *execution) reconcileMultipartParts(
	ctx context.Context,
	remoteParts []objectstore.MultipartPart,
) ([]int, error) {
	localParts := x.coordinator.partsSnapshot()
	localByNumber := make(map[int]jobs.TransferPart, len(localParts))
	for _, part := range localParts {
		localByNumber[part.Number] = part
	}
	remoteByNumber := make(map[int]objectstore.MultipartPart, len(remoteParts))
	for _, remote := range remoteParts {
		local, ok := localByNumber[remote.PartNumber]
		if !ok {
			return nil, fmt.Errorf("%w: remote part %d is outside the durable plan", ErrRemoteState, remote.PartNumber)
		}
		if remote.SizeBytes != local.SizeBytes {
			return nil, fmt.Errorf("%w: remote part %d has size %d, expected %d",
				ErrRemoteState,
				remote.PartNumber,
				remote.SizeBytes,
				local.SizeBytes,
			)
		}
		remoteByNumber[remote.PartNumber] = remote
	}

	for _, local := range localParts {
		expectedChecksum := x.digests.parts[local.Number]
		remote, remoteExists := remoteByNumber[local.Number]
		if local.Status == jobs.PartCompleted {
			if !remoteExists {
				return nil, fmt.Errorf("%w: durable completed part %d is missing remotely", ErrRemoteState, local.Number)
			}
			if local.ETag != remote.ETag ||
				local.ChecksumAlgorithm != string(expectedChecksum.Algorithm) ||
				local.ChecksumValue != expectedChecksum.Value {
				return nil, fmt.Errorf("%w: durable completed part %d does not match source or remote state",
					ErrRemoteState,
					local.Number,
				)
			}
			if remote.Checksum.Algorithm != objectstore.ChecksumNone && remote.Checksum != expectedChecksum {
				return nil, fmt.Errorf("%w: remote checksum for completed part %d changed", ErrRemoteState, local.Number)
			}
			continue
		}

		remoteProven := remoteExists && remote.Checksum == expectedChecksum
		if remoteProven {
			if local.Status != jobs.PartRunning {
				var err error
				local, err = x.coordinator.startPart(ctx, local.Number)
				if err != nil {
					return nil, err
				}
			}
			if _, err := x.coordinator.completePart(ctx, local.Number, remote.ETag, expectedChecksum); err != nil {
				return nil, err
			}
			continue
		}
		if local.Status == jobs.PartRunning {
			if _, err := x.coordinator.failPart(
				ctx,
				local.Number,
				"previous upload attempt was interrupted before durable completion",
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

func (x *execution) uploadParts(ctx context.Context, partNumbers []int) error {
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
			return x.uploadPart(taskCtx, task.ID)
		},
	)
}

func (x *execution) uploadPart(ctx context.Context, partNumber int) error {
	checksum := x.digests.parts[partNumber]
	for attempt := 1; ; attempt++ {
		part, err := x.coordinator.startPart(ctx, partNumber)
		if err != nil {
			return err
		}
		result, uploadErr := x.engine.backend.UploadPart(ctx, objectstore.UploadPartRequest{
			Object:     x.object,
			UploadID:   x.plan.MultipartUploadID,
			PartNumber: part.Number,
			Body:       io.NewSectionReader(x.source, part.OffsetBytes, part.SizeBytes),
			SizeBytes:  part.SizeBytes,
			Checksum:   checksum,
		})
		if uploadErr == nil {
			if err := result.Validate(); err != nil {
				uploadErr = fmt.Errorf("validate upload part result: %w", err)
			} else if result.Part.PartNumber != part.Number || result.Part.SizeBytes != part.SizeBytes {
				uploadErr = errors.New("object store returned metadata for a different upload part")
			} else if err := validateReturnedChecksum(checksum, result.Part.Checksum); err != nil {
				uploadErr = err
			}
		}
		if uploadErr == nil {
			_, err := x.coordinator.completePart(ctx, partNumber, result.Part.ETag, checksum)
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		isRetryable := retryable(uploadErr)
		x.controller.ObserveFailure(isRetryable)
		if _, err := x.coordinator.failPart(ctx, partNumber, failureReason(uploadErr)); err != nil {
			return errors.Join(uploadErr, err)
		}
		if attempt >= x.engine.options.Retry.MaxAttempts || !isRetryable {
			return uploadErr
		}
		if err := x.engine.options.Retry.Wait(ctx, attempt); err != nil {
			return err
		}
	}
}

func (x *execution) completeMultipart(ctx context.Context) error {
	parts, err := x.completedMultipartParts()
	if err != nil {
		return err
	}
	ifMatch, ifNoneMatch := writePreconditions(x.plan.Destination)
	var result objectstore.CompleteMultipartUploadResult
	err = x.engine.options.Retry.Do(ctx, func() error {
		if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
			return err
		}
		var callErr error
		result, callErr = x.engine.backend.CompleteMultipartUpload(ctx, objectstore.CompleteMultipartUploadRequest{
			Object:      x.object,
			UploadID:    x.plan.MultipartUploadID,
			Parts:       parts,
			IfMatch:     ifMatch,
			IfNoneMatch: ifNoneMatch,
		})
		return callErr
	})
	if err != nil {
		exists, remote, headErr := x.headDestination(ctx)
		if headErr == nil && exists && x.isOwnCompletedObject(remote) {
			return nil
		}
		if objectstore.ErrorHasKind(err, objectstore.ErrorConflict) {
			return fmt.Errorf("%w: conditional multipart completion failed: %v", ErrDestinationChanged, err)
		}
		return errors.Join(err, headErr)
	}
	if err := result.Validate(); err != nil {
		return fmt.Errorf("validate complete multipart upload result: %w", err)
	}
	return nil
}

func (x *execution) completedMultipartParts() ([]objectstore.MultipartPart, error) {
	local := x.coordinator.partsSnapshot()
	result := make([]objectstore.MultipartPart, 0, len(local))
	for _, part := range local {
		if part.Status != jobs.PartCompleted {
			return nil, fmt.Errorf("cannot complete multipart upload with part %d in status %s", part.Number, part.Status)
		}
		checksum := objectstore.Checksum{
			Algorithm: objectstore.ChecksumAlgorithm(part.ChecksumAlgorithm),
			Value:     part.ChecksumValue,
		}
		completed := objectstore.MultipartPart{
			PartNumber: part.Number,
			ETag:       part.ETag,
			Checksum:   checksum,
			SizeBytes:  part.SizeBytes,
		}
		if err := completed.Validate(); err != nil {
			return nil, err
		}
		result = append(result, completed)
	}
	return result, nil
}

func (x *execution) reconcileCompletedObject(ctx context.Context, remote objectstore.ObjectInfo) error {
	parts := x.coordinator.partsSnapshot()
	if len(parts) == 1 {
		part := parts[0]
		checksum := x.digests.parts[part.Number]
		if part.Status == jobs.PartCompleted {
			if part.ETag != remote.ETag ||
				part.ChecksumAlgorithm != string(checksum.Algorithm) ||
				part.ChecksumValue != checksum.Value {
				return fmt.Errorf("%w: completed single part differs from destination object", ErrRemoteState)
			}
			return nil
		}
		if part.Status != jobs.PartRunning {
			if _, err := x.coordinator.startPart(ctx, part.Number); err != nil {
				return err
			}
		}
		_, err := x.coordinator.completePart(ctx, part.Number, remote.ETag, checksum)
		return err
	}
	for _, part := range parts {
		expected := x.digests.parts[part.Number]
		if part.Status != jobs.PartCompleted ||
			part.ChecksumAlgorithm != string(expected.Algorithm) ||
			part.ChecksumValue != expected.Value {
			return fmt.Errorf("%w: completed multipart object has incomplete durable parts", ErrRemoteState)
		}
	}
	return nil
}

func (x *execution) headDestination(ctx context.Context) (bool, objectstore.ObjectInfo, error) {
	var result objectstore.ObjectInfo
	err := x.engine.options.Retry.Do(ctx, func() error {
		var callErr error
		result, callErr = x.engine.backend.HeadObject(ctx, objectstore.HeadObjectRequest{Object: x.object})
		return callErr
	})
	if objectstore.ErrorHasKind(err, objectstore.ErrorNotFound) {
		return false, objectstore.ObjectInfo{}, nil
	}
	if err != nil {
		return false, objectstore.ObjectInfo{}, err
	}
	if err := result.Validate(); err != nil {
		return false, objectstore.ObjectInfo{}, fmt.Errorf("validate destination object metadata: %w", err)
	}
	return true, result, nil
}

func (x *execution) isOwnCompletedObject(info objectstore.ObjectInfo) bool {
	if info.ContentLength != x.plan.TotalBytes {
		return false
	}
	if metadataValue(info.Metadata, MetadataJobID) != string(x.job.ID) ||
		metadataValue(info.Metadata, MetadataSourceSHA256) != x.digests.fullSHA256 {
		return false
	}
	if info.ChecksumType == objectstore.ChecksumTypeFullObject &&
		info.Checksum.Algorithm == objectstore.ChecksumSHA256 &&
		info.Checksum.Value != x.digests.fullSHA256 {
		return false
	}
	return true
}

func (x *execution) abortMultipart(ctx context.Context, clearPlan bool) error {
	uploadID := x.plan.MultipartUploadID
	if uploadID == "" {
		return nil
	}
	if err := x.engine.repository.CheckJobLease(ctx, x.lease, x.engine.now()); err != nil {
		return err
	}
	if err := x.abortRemoteID(ctx, uploadID); err != nil {
		return err
	}
	if !clearPlan {
		return nil
	}
	updated := x.plan
	updated.MultipartUploadID = ""
	now := x.engine.now()
	updated.UpdatedAt = now
	persisted, err := x.engine.repository.UpdateTransferPlan(
		ctx,
		x.lease,
		updated,
		updated.Revision,
		now,
	)
	if err != nil {
		return err
	}
	x.plan = persisted
	return nil
}

func (x *execution) abortRemoteID(ctx context.Context, uploadID string) error {
	err := x.engine.options.Retry.Do(ctx, func() error {
		return x.engine.backend.AbortMultipartUpload(ctx, objectstore.AbortMultipartUploadRequest{
			Object:   x.object,
			UploadID: uploadID,
		})
	})
	if objectstore.ErrorHasKind(err, objectstore.ErrorNotFound) {
		return nil
	}
	return err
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
		return fmt.Errorf("upload job cannot execute in status %s", c.job.Status)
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
		return jobs.TransferPart{}, fmt.Errorf("cannot start upload part %d from status %s", number, part.Status)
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
		return jobs.TransferPart{}, fmt.Errorf("cannot fail upload part %d from status %s", number, part.Status)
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
		return jobs.TransferPart{}, fmt.Errorf("cannot complete upload part %d from status %s", number, part.Status)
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

func (c *stateCoordinator) part(number int) (jobs.TransferPart, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	part, ok := c.parts[number]
	return part, ok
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

func (c *stateCoordinator) hasCompletedParts() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, part := range c.parts {
		if part.Status == jobs.PartCompleted {
			return true
		}
	}
	return false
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
		return fmt.Errorf("upload plan requires %d parts, got %d", plan.PartCount, len(parts))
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
			return fmt.Errorf("upload part %d does not match the durable plan", index+1)
		}
		offset += part.SizeBytes
	}
	if offset != plan.TotalBytes {
		return errors.New("upload parts do not cover the complete source")
	}
	return nil
}

func verifySourceIdentity(file *os.File, identity jobs.EndpointIdentity) error {
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat upload source: %w", err)
	}
	if !info.Mode().IsRegular() ||
		info.Size() != identity.SizeBytes ||
		!info.ModTime().UTC().Equal(identity.ModifiedAt.UTC()) {
		return fmt.Errorf("%w: expected size=%d modified=%s, got size=%d modified=%s",
			ErrSourceChanged,
			identity.SizeBytes,
			identity.ModifiedAt.UTC().Format(time.RFC3339Nano),
			info.Size(),
			info.ModTime().UTC().Format(time.RFC3339Nano),
		)
	}
	return nil
}

func validateDestinationIdentity(
	exists bool,
	info objectstore.ObjectInfo,
	identity jobs.EndpointIdentity,
) error {
	if !identity.Exists {
		if exists {
			return fmt.Errorf("%w: destination was created after planning", ErrDestinationChanged)
		}
		return nil
	}
	if !exists {
		return fmt.Errorf("%w: planned destination no longer exists", ErrDestinationChanged)
	}
	if info.ContentLength != identity.SizeBytes ||
		info.ETag != identity.ETag ||
		info.Object.VersionID != identity.VersionID ||
		!info.LastModified.UTC().Equal(identity.ModifiedAt.UTC()) {
		return fmt.Errorf("%w: current destination identity no longer matches the plan", ErrDestinationChanged)
	}
	return nil
}

func writePreconditions(identity jobs.EndpointIdentity) (string, string) {
	if identity.Exists {
		return identity.ETag, ""
	}
	return "", "*"
}

func validateReturnedChecksum(expected objectstore.Checksum, returned objectstore.Checksum) error {
	if returned.Algorithm == objectstore.ChecksumNone {
		return nil
	}
	if returned != expected {
		return fmt.Errorf("object store returned checksum %+v, expected %+v", returned, expected)
	}
	return nil
}

func consistencyFailure(err error) bool {
	return errors.Is(err, ErrSourceChanged) ||
		errors.Is(err, ErrDestinationChanged) ||
		errors.Is(err, ErrRemoteState)
}

func failureReason(err error) string {
	if err == nil {
		return "upload failed"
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
		reason = "upload failed"
	}
	if len(reason) > 1024 {
		reason = reason[:1024]
	}
	return reason
}

func cloneMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	result := make(map[string]string, len(metadata))
	for key, value := range metadata {
		result[key] = value
	}
	return result
}

func metadataValue(metadata map[string]string, key string) string {
	for candidate, value := range metadata {
		if strings.EqualFold(candidate, key) {
			return value
		}
	}
	return ""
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
