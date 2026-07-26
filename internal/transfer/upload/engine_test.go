package upload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

type uploadFixture struct {
	store *sqlite.Store
	job   jobs.Job
	plan  jobs.TransferPlan
	lease jobs.JobLease
}

func newUploadFixture(
	t *testing.T,
	content []byte,
	partSize int64,
) uploadFixture {
	t.Helper()
	ctx := context.Background()
	sourcePath := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(sourcePath, content, 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	info, err := os.Stat(sourcePath)
	if err != nil {
		t.Fatalf("Stat returned error: %v", err)
	}
	now := time.Now().UTC().Add(-time.Minute)
	job, err := jobs.NewTransferJob(
		jobs.ID("job_"+t.Name()),
		jobs.DirectionUpload,
		jobs.LocalPath(sourcePath),
		jobs.S3Object("my-bucket", "uploads/"+t.Name()),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Policy.PartSizeBytes = partSize

	store, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Fatalf("sqlite Close returned error: %v", err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("sqlite Init returned error: %v", err)
	}
	job, err = store.SaveJob(ctx, job, 0)
	if err != nil {
		t.Fatalf("SaveJob returned error: %v", err)
	}
	plan, parts, err := jobs.NewTransferPlan(
		job,
		jobs.LocalFileIdentity(job.Source, info.Size(), info.ModTime()),
		jobs.MissingEndpoint(job.Destination),
		"",
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	plan, job, err = store.CreateTransferPlan(ctx, plan, parts, job.Revision)
	if err != nil {
		t.Fatalf("CreateTransferPlan returned error: %v", err)
	}
	lease, err := store.AcquireJobLease(ctx, job.ID, "test-worker", time.Hour, time.Now().UTC())
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}
	return uploadFixture{store: store, job: job, plan: plan, lease: lease}
}

func testOptions(concurrency int) Options {
	return Options{
		Concurrency: concurrency,
		Retry: RetryPolicy{
			MaxAttempts: 3,
			BaseDelay:   time.Nanosecond,
			MaxDelay:    time.Nanosecond,
			Sleep: func(ctx context.Context, _ time.Duration) error {
				return ctx.Err()
			},
			Jitter: func(time.Duration) time.Duration {
				return 0
			},
		},
		CleanupTimeout: time.Second,
	}
}

func TestSingleUploadRetriesAndCommitsVerifiedProgress(t *testing.T) {
	content := []byte("single upload payload")
	fixture := newUploadFixture(t, content, 1024)
	backend := newFakeBackend()
	backend.putTemporaryFailures = 2
	engine, err := New(fixture.store, backend, testOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	job, err := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	parts, err := fixture.store.ListTransferParts(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	if job.Status != jobs.StatusCompleted ||
		job.Progress.TransferredBytes != int64(len(content)) ||
		len(parts) != 1 ||
		parts[0].Status != jobs.PartCompleted ||
		parts[0].Attempts != 3 {
		t.Fatalf("unexpected durable upload state: job=%+v parts=%+v", job, parts)
	}

	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.putCalls != 3 || !bytes.Equal(backend.objectBody, content) {
		t.Fatalf("unexpected PutObject state: calls=%d body=%q", backend.putCalls, backend.objectBody)
	}
	if backend.object.Metadata[MetadataJobID] != string(job.ID) ||
		backend.object.Metadata[MetadataSourceSHA256] != sha256Base64(content) {
		t.Fatalf("completion metadata missing: %+v", backend.object.Metadata)
	}
}

func TestMultipartUploadBoundsConcurrencyAndRetriesParts(t *testing.T) {
	content := []byte("abcdefghijkl")
	fixture := newUploadFixture(t, content, 2)
	backend := newFakeBackend()
	backend.partDelay = 20 * time.Millisecond
	backend.partTemporaryFailures[2] = 1
	engine, err := New(fixture.store, backend, testOptions(2))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	parts, err := fixture.store.ListTransferParts(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	for _, part := range parts {
		if part.Status != jobs.PartCompleted {
			t.Fatalf("part was not completed: %+v", part)
		}
		if part.Number == 2 && part.Attempts != 2 {
			t.Fatalf("expected part 2 to record two attempts, got %+v", part)
		}
	}

	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.maxActiveParts != 2 {
		t.Fatalf("expected concurrency 2, got %d", backend.maxActiveParts)
	}
	if backend.createCalls != 1 || backend.completeCalls != 1 {
		t.Fatalf("unexpected multipart lifecycle calls: create=%d complete=%d", backend.createCalls, backend.completeCalls)
	}
	if !bytes.Equal(backend.objectBody, content) {
		t.Fatalf("multipart object mismatch: %q", backend.objectBody)
	}
}

func TestMultipartUploadAdaptsConcurrencyWithinDurableBounds(t *testing.T) {
	content := []byte("abcdefghijklmnopqrstuvwx")
	fixture := newUploadFixture(t, content, 2)
	fixture.job.Policy.MinConcurrency = 1
	fixture.job.Policy.InitialConcurrency = 1
	fixture.job.Policy.MaxConcurrency = 4
	var err error
	fixture.job, err = fixture.store.SaveLeasedJob(
		context.Background(),
		fixture.lease,
		fixture.job,
		fixture.job.Revision,
		time.Now().UTC(),
	)
	if err != nil {
		t.Fatalf("SaveLeasedJob returned error: %v", err)
	}

	backend := newFakeBackend()
	backend.partDelay = 20 * time.Millisecond
	options := testOptions(0)
	options.Adaptive.IncreaseAfter = 1
	var observationsMu sync.Mutex
	var observations []adaptive.Snapshot
	options.OnConcurrencyChange = func(snapshot adaptive.Snapshot) {
		observationsMu.Lock()
		observations = append(observations, snapshot)
		observationsMu.Unlock()
	}
	engine, err := New(fixture.store, backend, options)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	backend.mu.Lock()
	maxActive := backend.maxActiveParts
	backend.mu.Unlock()
	if maxActive != 4 {
		t.Fatalf("maximum active upload parts = %d, want 4", maxActive)
	}
	observationsMu.Lock()
	defer observationsMu.Unlock()
	if len(observations) != fixture.plan.PartCount {
		t.Fatalf("adaptive observations = %d, want %d", len(observations), fixture.plan.PartCount)
	}
	if observations[len(observations)-1].Current != 4 {
		t.Fatalf("final adaptive snapshot = %+v, want concurrency 4", observations[len(observations)-1])
	}
}

func TestMultipartResumeReusesCommittedRemoteParts(t *testing.T) {
	content := []byte("abcdefgh")
	fixture := newUploadFixture(t, content, 2)
	backend := newFakeBackend()
	backend.permanentPartFailure = 2
	options := testOptions(1)
	engine, err := New(fixture.store, backend, options)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err == nil {
		t.Fatal("expected first execution to fail")
	}
	firstParts, err := fixture.store.ListTransferParts(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	if firstParts[0].Status != jobs.PartCompleted || firstParts[1].Status != jobs.PartFailed {
		t.Fatalf("unexpected interrupted state: %+v", firstParts)
	}

	backend.mu.Lock()
	backend.permanentPartFailure = 0
	firstPartCalls := backend.partCalls[1]
	backend.mu.Unlock()
	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("resumed Execute returned error: %v", err)
	}

	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.createCalls != 1 {
		t.Fatalf("resume created a second multipart upload: %d", backend.createCalls)
	}
	if backend.partCalls[1] != firstPartCalls {
		t.Fatalf("resume re-uploaded committed part 1: before=%d after=%d", firstPartCalls, backend.partCalls[1])
	}
}

func TestMultipartResumeAdoptsChecksumVerifiedRemotePart(t *testing.T) {
	content := []byte("abcdefgh")
	fixture := newUploadFixture(t, content, 2)
	backend := newFakeBackend()
	object := objectstore.NewObject(
		fixture.plan.Destination.Location.Bucket,
		fixture.plan.Destination.Location.Key,
	)
	created, err := backend.CreateMultipartUpload(
		context.Background(),
		objectstore.CreateMultipartUploadRequest{
			Object:            object,
			ChecksumAlgorithm: objectstore.ChecksumSHA256,
			Metadata: map[string]string{
				MetadataJobID:        string(fixture.job.ID),
				MetadataSourceSHA256: sha256Base64(content),
			},
		},
	)
	if err != nil {
		t.Fatalf("CreateMultipartUpload returned error: %v", err)
	}
	firstChecksum := objectstore.Checksum{
		Algorithm: objectstore.ChecksumSHA256,
		Value:     sha256Base64(content[:2]),
	}
	if _, err := backend.UploadPart(context.Background(), objectstore.UploadPartRequest{
		Object:     object,
		UploadID:   created.UploadID,
		PartNumber: 1,
		Body:       bytes.NewReader(content[:2]),
		SizeBytes:  2,
		Checksum:   firstChecksum,
	}); err != nil {
		t.Fatalf("UploadPart returned error: %v", err)
	}
	plan := fixture.plan
	plan.MultipartUploadID = created.UploadID
	now := time.Now().UTC()
	plan.UpdatedAt = now
	plan, err = fixture.store.UpdateTransferPlan(
		context.Background(),
		fixture.lease,
		plan,
		plan.Revision,
		now,
	)
	if err != nil {
		t.Fatalf("UpdateTransferPlan returned error: %v", err)
	}
	fixture.plan = plan

	engine, err := New(fixture.store, backend, testOptions(2))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.partCalls[1] != 1 {
		t.Fatalf("checksum-verified remote part was uploaded again: %d calls", backend.partCalls[1])
	}
}

func TestMultipartCompletionRecoversFromLostResponse(t *testing.T) {
	fixture := newUploadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeBackend()
	backend.loseCompleteResponse = true
	engine, err := New(fixture.store, backend, testOptions(2))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	job, err := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if job.Status != jobs.StatusCompleted {
		t.Fatalf("lost completion response did not reconcile job: %+v", job)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.completeCalls != 2 {
		t.Fatalf("expected completion retry after lost response, got %d calls", backend.completeCalls)
	}
}

func TestContextCancellationPreservesMultipartForResume(t *testing.T) {
	fixture := newUploadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeBackend()
	backend.partDelay = 200 * time.Millisecond
	engine, err := New(fixture.store, backend, testOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = engine.Execute(ctx, fixture.lease)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error, got %v", err)
	}
	plan, err := fixture.store.FindTransferPlan(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindTransferPlan returned error: %v", err)
	}
	if plan.MultipartUploadID == "" {
		t.Fatal("context cancellation discarded resumable multipart state")
	}
	backend.mu.Lock()
	if backend.abortCalls != 0 {
		t.Fatalf("context cancellation aborted resumable upload %d times", backend.abortCalls)
	}
	backend.partDelay = 0
	backend.mu.Unlock()

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("resume after cancellation returned error: %v", err)
	}
}

func TestCancelAbortsMultipartAndCancelsJob(t *testing.T) {
	fixture := newUploadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeBackend()
	backend.permanentPartFailure = 1
	engine, err := New(fixture.store, backend, testOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if err := engine.Execute(context.Background(), fixture.lease); err == nil {
		t.Fatal("expected execution failure before cancellation")
	}

	if err := engine.Cancel(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	job, err := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	plan, err := fixture.store.FindTransferPlan(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindTransferPlan returned error: %v", err)
	}
	if job.Status != jobs.StatusCancelled || plan.MultipartUploadID != "" {
		t.Fatalf("unexpected cancelled state: job=%+v plan=%+v", job, plan)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.abortCalls != 1 {
		t.Fatalf("expected one multipart abort, got %d", backend.abortCalls)
	}
}

func TestDestinationChangeIsRejectedBeforeUpload(t *testing.T) {
	fixture := newUploadFixture(t, []byte("payload"), 1024)
	backend := newFakeBackend()
	backend.object = &objectstore.ObjectInfo{
		Object:        objectstore.NewObject("my-bucket", "uploads/"+t.Name()),
		ContentLength: 5,
		ETag:          "other-etag",
		LastModified:  time.Now().UTC(),
		Metadata:      map[string]string{"owner": "other-writer"},
	}
	backend.objectBody = []byte("other")
	engine, err := New(fixture.store, backend, testOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	err = engine.Execute(context.Background(), fixture.lease)
	if !errors.Is(err, ErrDestinationChanged) {
		t.Fatalf("expected ErrDestinationChanged, got %v", err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.putCalls != 0 || backend.createCalls != 0 {
		t.Fatalf("destination conflict performed upload calls: put=%d create=%d", backend.putCalls, backend.createCalls)
	}
}

func TestConditionalMultipartCompletionRejectsDestinationRace(t *testing.T) {
	fixture := newUploadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeBackend()
	backend.replaceDestinationBeforeComplete = true
	engine, err := New(fixture.store, backend, testOptions(2))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	err = engine.Execute(context.Background(), fixture.lease)
	if !errors.Is(err, ErrDestinationChanged) {
		t.Fatalf("expected ErrDestinationChanged, got %v", err)
	}
	plan, findErr := fixture.store.FindTransferPlan(context.Background(), fixture.job.ID)
	if findErr != nil {
		t.Fatalf("FindTransferPlan returned error: %v", findErr)
	}
	if plan.MultipartUploadID != "" {
		t.Fatalf("conflicting multipart upload was not cleared: %+v", plan)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.abortCalls != 1 || string(backend.objectBody) != "concurrent" {
		t.Fatalf("unexpected conflict cleanup: aborts=%d body=%q", backend.abortCalls, backend.objectBody)
	}
}

func TestChangedSourceFailsJobBeforeNetworkCalls(t *testing.T) {
	fixture := newUploadFixture(t, []byte("payload"), 1024)
	if err := os.WriteFile(
		fixture.plan.Source.Location.Path,
		[]byte("changed payload with a different size"),
		0o600,
	); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	backend := newFakeBackend()
	engine, err := New(fixture.store, backend, testOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	err = engine.Execute(context.Background(), fixture.lease)
	if !errors.Is(err, ErrSourceChanged) {
		t.Fatalf("expected ErrSourceChanged, got %v", err)
	}
	job, findErr := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if findErr != nil {
		t.Fatalf("FindJobByID returned error: %v", findErr)
	}
	if job.Status != jobs.StatusFailed {
		t.Fatalf("changed source did not fail the job: %+v", job)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.putCalls != 0 || backend.createCalls != 0 {
		t.Fatalf("changed source performed network writes: put=%d create=%d", backend.putCalls, backend.createCalls)
	}
}

func TestLostLeaseStopsWithoutMutatingJob(t *testing.T) {
	fixture := newUploadFixture(t, []byte("payload"), 1024)
	backend := newFakeBackend()
	options := testOptions(1)
	options.Now = func() time.Time {
		return fixture.lease.ExpiresAt
	}
	engine, err := New(fixture.store, backend, options)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	err = engine.Execute(context.Background(), fixture.lease)
	if !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}
	job, findErr := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if findErr != nil {
		t.Fatalf("FindJobByID returned error: %v", findErr)
	}
	if job.Status != jobs.StatusPending || job.Revision != fixture.job.Revision {
		t.Fatalf("lost worker mutated job state: %+v", job)
	}
}

type fakeUploadSession struct {
	metadata map[string]string
	parts    map[int]objectstore.MultipartPart
	data     map[int][]byte
}

type fakeBackend struct {
	mu sync.Mutex

	object     *objectstore.ObjectInfo
	objectBody []byte
	uploads    map[string]*fakeUploadSession
	nextUpload int

	putCalls                         int
	createCalls                      int
	listCalls                        int
	completeCalls                    int
	abortCalls                       int
	partCalls                        map[int]int
	activeParts                      int
	maxActiveParts                   int
	partDelay                        time.Duration
	putTemporaryFailures             int
	partTemporaryFailures            map[int]int
	permanentPartFailure             int
	loseCompleteResponse             bool
	replaceDestinationBeforeComplete bool
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		uploads:               make(map[string]*fakeUploadSession),
		partCalls:             make(map[int]int),
		partTemporaryFailures: make(map[int]int),
	}
}

func (b *fakeBackend) HeadObject(
	_ context.Context,
	req objectstore.HeadObjectRequest,
) (objectstore.ObjectInfo, error) {
	if err := req.Validate(); err != nil {
		return objectstore.ObjectInfo{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.object == nil {
		return objectstore.ObjectInfo{}, backendError("head object", objectstore.ErrorNotFound)
	}
	result := *b.object
	result.Metadata = copyMetadata(result.Metadata)
	return result, nil
}

func (b *fakeBackend) GetObjectRange(
	context.Context,
	objectstore.GetObjectRangeRequest,
) (io.ReadCloser, error) {
	return nil, errors.New("unexpected GetObjectRange call")
}

func (b *fakeBackend) PutObject(
	ctx context.Context,
	req objectstore.PutObjectRequest,
) (objectstore.PutObjectResult, error) {
	if err := req.Validate(); err != nil {
		return objectstore.PutObjectResult{}, err
	}
	b.mu.Lock()
	b.putCalls++
	if b.putTemporaryFailures > 0 {
		b.putTemporaryFailures--
		b.mu.Unlock()
		return objectstore.PutObjectResult{}, backendError("put object", objectstore.ErrorTemporary)
	}
	if err := b.checkPreconditionsLocked(req.IfMatch, req.IfNoneMatch); err != nil {
		b.mu.Unlock()
		return objectstore.PutObjectResult{}, err
	}
	b.mu.Unlock()

	body, err := io.ReadAll(req.Body)
	if err != nil {
		return objectstore.PutObjectResult{}, err
	}
	if err := verifyFakeChecksum(body, req.Checksum); err != nil {
		return objectstore.PutObjectResult{}, err
	}
	select {
	case <-ctx.Done():
		return objectstore.PutObjectResult{}, ctx.Err()
	default:
	}
	result := objectstore.PutObjectResult{ETag: "single-etag", Checksum: req.Checksum}
	b.mu.Lock()
	b.objectBody = append([]byte(nil), body...)
	b.object = &objectstore.ObjectInfo{
		Object:        req.Object,
		ContentLength: int64(len(body)),
		ETag:          result.ETag,
		LastModified:  time.Now().UTC(),
		Checksum:      req.Checksum,
		ChecksumType:  objectstore.ChecksumTypeFullObject,
		Encryption:    req.Encryption,
		Metadata:      copyMetadata(req.Metadata),
	}
	b.mu.Unlock()
	return result, nil
}

func (b *fakeBackend) CreateMultipartUpload(
	_ context.Context,
	req objectstore.CreateMultipartUploadRequest,
) (objectstore.CreateMultipartUploadResult, error) {
	if err := req.Validate(); err != nil {
		return objectstore.CreateMultipartUploadResult{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.createCalls++
	b.nextUpload++
	uploadID := fmt.Sprintf("upload-%d", b.nextUpload)
	b.uploads[uploadID] = &fakeUploadSession{
		metadata: copyMetadata(req.Metadata),
		parts:    make(map[int]objectstore.MultipartPart),
		data:     make(map[int][]byte),
	}
	return objectstore.CreateMultipartUploadResult{UploadID: uploadID}, nil
}

func (b *fakeBackend) UploadPart(
	ctx context.Context,
	req objectstore.UploadPartRequest,
) (objectstore.UploadPartResult, error) {
	if err := req.Validate(); err != nil {
		return objectstore.UploadPartResult{}, err
	}
	b.mu.Lock()
	b.partCalls[req.PartNumber]++
	b.activeParts++
	if b.activeParts > b.maxActiveParts {
		b.maxActiveParts = b.activeParts
	}
	delay := b.partDelay
	temporary := b.partTemporaryFailures[req.PartNumber] > 0
	if temporary {
		b.partTemporaryFailures[req.PartNumber]--
	}
	permanent := b.permanentPartFailure == req.PartNumber
	_, exists := b.uploads[req.UploadID]
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.activeParts--
		b.mu.Unlock()
	}()

	if !exists {
		return objectstore.UploadPartResult{}, backendError("upload part", objectstore.ErrorNotFound)
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return objectstore.UploadPartResult{}, ctx.Err()
		case <-timer.C:
		}
	}
	if temporary {
		return objectstore.UploadPartResult{}, backendError("upload part", objectstore.ErrorTemporary)
	}
	if permanent {
		return objectstore.UploadPartResult{}, backendError("upload part", objectstore.ErrorPermissionDenied)
	}
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return objectstore.UploadPartResult{}, err
	}
	if err := verifyFakeChecksum(body, req.Checksum); err != nil {
		return objectstore.UploadPartResult{}, err
	}
	part := objectstore.MultipartPart{
		PartNumber: req.PartNumber,
		ETag:       fmt.Sprintf("part-%d-etag", req.PartNumber),
		Checksum:   req.Checksum,
		SizeBytes:  int64(len(body)),
	}
	b.mu.Lock()
	session := b.uploads[req.UploadID]
	session.parts[req.PartNumber] = part
	session.data[req.PartNumber] = append([]byte(nil), body...)
	b.mu.Unlock()
	return objectstore.UploadPartResult{Part: part}, nil
}

func (b *fakeBackend) ListParts(
	_ context.Context,
	req objectstore.ListPartsRequest,
) (objectstore.ListPartsResult, error) {
	if err := req.Validate(); err != nil {
		return objectstore.ListPartsResult{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listCalls++
	session, ok := b.uploads[req.UploadID]
	if !ok {
		return objectstore.ListPartsResult{}, backendError("list parts", objectstore.ErrorNotFound)
	}
	parts := make([]objectstore.MultipartPart, 0, len(session.parts))
	for _, part := range session.parts {
		parts = append(parts, part)
	}
	sort.Slice(parts, func(i int, j int) bool {
		return parts[i].PartNumber < parts[j].PartNumber
	})
	return objectstore.ListPartsResult{Parts: parts}, nil
}

func (b *fakeBackend) CompleteMultipartUpload(
	_ context.Context,
	req objectstore.CompleteMultipartUploadRequest,
) (objectstore.CompleteMultipartUploadResult, error) {
	if err := req.Validate(); err != nil {
		return objectstore.CompleteMultipartUploadResult{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.completeCalls++
	session, ok := b.uploads[req.UploadID]
	if !ok {
		return objectstore.CompleteMultipartUploadResult{}, backendError("complete multipart upload", objectstore.ErrorNotFound)
	}
	if b.replaceDestinationBeforeComplete {
		b.replaceDestinationBeforeComplete = false
		b.objectBody = []byte("concurrent")
		b.object = &objectstore.ObjectInfo{
			Object:        req.Object,
			ContentLength: int64(len(b.objectBody)),
			ETag:          "concurrent-etag",
			LastModified:  time.Now().UTC(),
			Metadata:      map[string]string{"owner": "concurrent-writer"},
		}
	}
	if err := b.checkPreconditionsLocked(req.IfMatch, req.IfNoneMatch); err != nil {
		return objectstore.CompleteMultipartUploadResult{}, err
	}
	var body []byte
	for _, requested := range req.Parts {
		stored, exists := session.parts[requested.PartNumber]
		if !exists || stored != requested {
			return objectstore.CompleteMultipartUploadResult{}, backendError(
				"complete multipart upload",
				objectstore.ErrorInvalidRequest,
			)
		}
		body = append(body, session.data[requested.PartNumber]...)
	}
	b.objectBody = body
	b.object = &objectstore.ObjectInfo{
		Object:        req.Object,
		ContentLength: int64(len(body)),
		ETag:          "multipart-etag",
		LastModified:  time.Now().UTC(),
		Checksum: objectstore.Checksum{
			Algorithm: objectstore.ChecksumSHA256,
			Value:     "provider-composite-checksum",
		},
		ChecksumType: objectstore.ChecksumTypeComposite,
		Metadata:     copyMetadata(session.metadata),
	}
	delete(b.uploads, req.UploadID)
	if b.loseCompleteResponse {
		b.loseCompleteResponse = false
		return objectstore.CompleteMultipartUploadResult{}, backendError(
			"complete multipart upload",
			objectstore.ErrorTemporary,
		)
	}
	return objectstore.CompleteMultipartUploadResult{ETag: "multipart-etag"}, nil
}

func (b *fakeBackend) AbortMultipartUpload(
	_ context.Context,
	req objectstore.AbortMultipartUploadRequest,
) error {
	if err := req.Validate(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.abortCalls++
	if _, ok := b.uploads[req.UploadID]; !ok {
		return backendError("abort multipart upload", objectstore.ErrorNotFound)
	}
	delete(b.uploads, req.UploadID)
	return nil
}

func (b *fakeBackend) checkPreconditionsLocked(ifMatch string, ifNoneMatch string) error {
	if ifNoneMatch == "*" && b.object != nil {
		return backendError("conditional write", objectstore.ErrorConflict)
	}
	if ifMatch != "" && (b.object == nil || b.object.ETag != ifMatch) {
		return backendError("conditional write", objectstore.ErrorConflict)
	}
	return nil
}

func backendError(operation string, kind objectstore.ErrorKind) error {
	return &objectstore.BackendError{
		Operation: operation,
		Kind:      kind,
		Code:      string(kind),
		Err:       errors.New("fake backend failure"),
	}
}

func verifyFakeChecksum(body []byte, checksum objectstore.Checksum) error {
	if checksum.Algorithm == objectstore.ChecksumNone {
		return nil
	}
	if checksum.Algorithm != objectstore.ChecksumSHA256 {
		return errors.New("fake backend only supports SHA256 checksums")
	}
	if checksum.Value != sha256Base64(body) {
		return errors.New("fake backend checksum mismatch")
	}
	return nil
}

func sha256Base64(body []byte) string {
	sum := sha256.Sum256(body)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func copyMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	result := make(map[string]string, len(metadata))
	for key, value := range metadata {
		result[key] = value
	}
	return result
}
