package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

type downloadFixture struct {
	store       *sqlite.Store
	job         jobs.Job
	plan        jobs.TransferPlan
	lease       jobs.JobLease
	source      objectstore.ObjectInfo
	content     []byte
	destination string
	temporary   string
}

type failCompletionRepository struct {
	jobs.Repository
	fail bool
}

func (r *failCompletionRepository) SaveLeasedJob(
	ctx context.Context,
	lease jobs.JobLease,
	job jobs.Job,
	expectedRevision int64,
	now time.Time,
) (jobs.Job, error) {
	if r.fail && job.Status == jobs.StatusCompleted {
		r.fail = false
		return jobs.Job{}, errors.New("injected completion persistence failure")
	}
	return r.Repository.SaveLeasedJob(ctx, lease, job, expectedRevision, now)
}

func newDownloadFixture(
	t *testing.T,
	content []byte,
	partSize int64,
) downloadFixture {
	t.Helper()
	ctx := context.Background()
	directory := t.TempDir()
	destination := filepath.Join(directory, "destination.bin")
	temporary := filepath.Join(directory, ".destination.bin.s3flow-part")
	now := time.Now().UTC().Add(-time.Minute)
	sourceLocation := jobs.S3Object("my-bucket", "downloads/"+t.Name())
	job, err := jobs.NewTransferJob(
		jobs.ID("job_"+t.Name()),
		jobs.DirectionDownload,
		sourceLocation,
		jobs.LocalPath(destination),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Policy.PartSizeBytes = partSize
	job.Policy.InitialConcurrency = 2
	job.Policy.MaxConcurrency = 4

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

	modifiedAt := now.Add(-time.Minute)
	sourceObject := objectstore.NewObject(sourceLocation.Bucket, sourceLocation.Key)
	sourceObject.VersionID = "version-1"
	source := objectstore.ObjectInfo{
		Object:        sourceObject,
		ContentLength: int64(len(content)),
		ETag:          `"source-etag"`,
		LastModified:  modifiedAt,
		Checksum: objectstore.Checksum{
			Algorithm: objectstore.ChecksumSHA256,
			Value:     downloadSHA256Base64(content),
		},
		ChecksumType: objectstore.ChecksumTypeFullObject,
	}
	plan, parts, err := jobs.NewTransferPlan(
		job,
		jobs.S3ObjectIdentity(
			job.Source,
			source.ContentLength,
			source.LastModified,
			source.ETag,
			source.Object.VersionID,
		),
		jobs.MissingEndpoint(job.Destination),
		temporary,
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	plan, job, err = store.CreateTransferPlan(ctx, plan, parts, job.Revision)
	if err != nil {
		t.Fatalf("CreateTransferPlan returned error: %v", err)
	}
	lease, err := store.AcquireJobLease(
		ctx,
		job.ID,
		"test-worker",
		time.Hour,
		time.Now().UTC(),
	)
	if err != nil {
		t.Fatalf("AcquireJobLease returned error: %v", err)
	}
	return downloadFixture{
		store:       store,
		job:         job,
		plan:        plan,
		lease:       lease,
		source:      source,
		content:     append([]byte(nil), content...),
		destination: destination,
		temporary:   temporary,
	}
}

func downloadTestOptions(concurrency int) Options {
	return Options{
		Concurrency:       concurrency,
		ChecksumAlgorithm: objectstore.ChecksumSHA256,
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
	}
}

func TestParallelDownloadCommitsVerifiedProgressAndPromotesAtomically(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefghijkl"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.delay = 20 * time.Millisecond
	engine, err := New(fixture.store, backend, downloadTestOptions(2))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	actual, err := os.ReadFile(fixture.destination)
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	if !bytes.Equal(actual, fixture.content) {
		t.Fatalf("downloaded content mismatch: got %q want %q", actual, fixture.content)
	}
	if _, err := os.Lstat(fixture.temporary); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary file still exists after promotion: %v", err)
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
		job.Progress.TransferredBytes != int64(len(fixture.content)) ||
		job.Progress.CompletedParts != int64(len(parts)) {
		t.Fatalf("unexpected durable download state: %+v", job)
	}
	for _, part := range parts {
		if part.Status != jobs.PartCompleted ||
			part.ChecksumAlgorithm != string(objectstore.ChecksumSHA256) ||
			part.ChecksumValue == "" ||
			part.ETag != fixture.source.ETag {
			t.Fatalf("part was not durably verified: %+v", part)
		}
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.maxActive != 2 {
		t.Fatalf("expected concurrency 2, got %d", backend.maxActive)
	}
	if backend.headCalls != 2 {
		t.Fatalf("expected source validation before and after transfer, got %d HEAD calls", backend.headCalls)
	}
}

func TestParallelDownloadAdaptsConcurrencyWithinDurableBounds(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefghijklmnopqrstuvwx"), 2)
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

	backend := newFakeDownloadBackend(fixture)
	backend.delay = 20 * time.Millisecond
	options := downloadTestOptions(0)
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
	maxActive := backend.maxActive
	backend.mu.Unlock()
	if maxActive != 4 {
		t.Fatalf("maximum active download parts = %d, want 4", maxActive)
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

func TestShortRangeReadRetriesAndRecordsAttempt(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.shortFailures[1] = 1
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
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
	if parts[0].Attempts != 2 || parts[0].Status != jobs.PartCompleted {
		t.Fatalf("short read was not retried durably: %+v", parts[0])
	}
}

func TestContextCancellationPreservesTemporaryFileForResume(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.delay = 200 * time.Millisecond
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = engine.Execute(ctx, fixture.lease)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error, got %v", err)
	}
	if _, err := os.Stat(fixture.temporary); err != nil {
		t.Fatalf("cancellation did not preserve temporary file: %v", err)
	}
	backend.mu.Lock()
	backend.delay = 0
	backend.mu.Unlock()

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("resume after cancellation returned error: %v", err)
	}
	actual, err := os.ReadFile(fixture.destination)
	if err != nil || !bytes.Equal(actual, fixture.content) {
		t.Fatalf("resumed download mismatch: content=%q err=%v", actual, err)
	}
}

func TestResumeReusesCompletedRanges(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.permanentFailure = 2
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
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
	backend.permanentFailure = 0
	firstPartCalls := backend.getCalls[1]
	backend.mu.Unlock()

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("resumed Execute returned error: %v", err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.getCalls[1] != firstPartCalls {
		t.Fatalf(
			"resume downloaded verified part 1 again: before=%d after=%d",
			firstPartCalls,
			backend.getCalls[1],
		)
	}
}

func TestResumeRepairsCorruptedCompletedRange(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.permanentFailure = 2
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if err := engine.Execute(context.Background(), fixture.lease); err == nil {
		t.Fatal("expected first execution to fail")
	}
	file, err := os.OpenFile(fixture.temporary, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile returned error: %v", err)
	}
	if _, err := file.WriteAt([]byte("zz"), 0); err != nil {
		_ = file.Close()
		t.Fatalf("WriteAt returned error: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	backend.mu.Lock()
	backend.permanentFailure = 0
	firstPartCalls := backend.getCalls[1]
	backend.mu.Unlock()

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("resumed Execute returned error: %v", err)
	}
	actual, err := os.ReadFile(fixture.destination)
	if err != nil || !bytes.Equal(actual, fixture.content) {
		t.Fatalf("repaired download mismatch: content=%q err=%v", actual, err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.getCalls[1] != firstPartCalls+1 {
		t.Fatalf("corrupted part was not fetched exactly once for repair: %+v", backend.getCalls)
	}
}

func TestSourceIdentityChangeFailsBeforeRangeReads(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("payload"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.source.ETag = `"changed-etag"`
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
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
	if len(backend.getCalls) != 0 {
		t.Fatalf("changed source performed range reads: %+v", backend.getCalls)
	}
}

func TestDestinationRaceIsRejectedBeforePromotion(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.afterGet = func(call int) {
		if call == fixture.plan.PartCount {
			if err := os.WriteFile(fixture.destination, []byte("concurrent"), 0o600); err != nil {
				panic(err)
			}
		}
	}
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	err = engine.Execute(context.Background(), fixture.lease)
	if !errors.Is(err, ErrDestinationChanged) {
		t.Fatalf("expected ErrDestinationChanged, got %v", err)
	}
	actual, readErr := os.ReadFile(fixture.destination)
	if readErr != nil || string(actual) != "concurrent" {
		t.Fatalf("destination race was overwritten: content=%q err=%v", actual, readErr)
	}
	if _, statErr := os.Stat(fixture.temporary); statErr != nil {
		t.Fatalf("destination conflict did not preserve resumable data: %v", statErr)
	}
}

func TestFullObjectChecksumMismatchDoesNotPromote(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.content = []byte("abcdEfgh")
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	err = engine.Execute(context.Background(), fixture.lease)
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}
	if _, statErr := os.Lstat(fixture.destination); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("checksum mismatch published a destination: %v", statErr)
	}
	if _, statErr := os.Stat(fixture.temporary); statErr != nil {
		t.Fatalf("checksum mismatch did not preserve diagnostic data: %v", statErr)
	}
}

func TestCompositeProviderChecksumIsNotComparedWithFullFile(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.source.ChecksumType = objectstore.ChecksumTypeComposite
	backend.source.Checksum.Value = "provider-composite-checksum"
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	actual, err := os.ReadFile(fixture.destination)
	if err != nil || !bytes.Equal(actual, fixture.content) {
		t.Fatalf("download with composite provider checksum failed: content=%q err=%v", actual, err)
	}
}

func TestPromotionRecoveryCompletesJobAfterLostDatabaseWrite(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	repository := &failCompletionRepository{
		Repository: fixture.store,
		fail:       true,
	}
	engine, err := New(repository, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err == nil {
		t.Fatal("expected injected completion persistence failure")
	}
	if _, err := os.Stat(fixture.destination); err != nil {
		t.Fatalf("download was not promoted before injected failure: %v", err)
	}
	job, err := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if job.Status != jobs.StatusRunning {
		t.Fatalf("injected failure unexpectedly completed durable job: %+v", job)
	}

	recoveryEngine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New recovery engine returned error: %v", err)
	}
	if err := recoveryEngine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("recovery Execute returned error: %v", err)
	}
	job, err = fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindJobByID after recovery returned error: %v", err)
	}
	if job.Status != jobs.StatusCompleted {
		t.Fatalf("recovery did not complete durable job: %+v", job)
	}
}

func TestEmptyObjectDownloadDoesNotIssueRangeRequest(t *testing.T) {
	fixture := newDownloadFixture(t, nil, 2)
	backend := newFakeDownloadBackend(fixture)
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if err := engine.Execute(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	info, err := os.Stat(fixture.destination)
	if err != nil {
		t.Fatalf("Stat returned error: %v", err)
	}
	if info.Size() != 0 {
		t.Fatalf("empty download has size %d", info.Size())
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.getCalls) != 0 {
		t.Fatalf("empty download issued range reads: %+v", backend.getCalls)
	}
}

func TestCancelRemovesTemporaryFileAndCancelsJob(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("abcdefgh"), 2)
	backend := newFakeDownloadBackend(fixture)
	backend.permanentFailure = 2
	engine, err := New(fixture.store, backend, downloadTestOptions(1))
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if err := engine.Execute(context.Background(), fixture.lease); err == nil {
		t.Fatal("expected execution failure before cancellation")
	}

	if err := engine.Cancel(context.Background(), fixture.lease); err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if _, err := os.Lstat(fixture.temporary); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary file still exists after cancellation: %v", err)
	}
	job, err := fixture.store.FindJobByID(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	if job.Status != jobs.StatusCancelled {
		t.Fatalf("unexpected cancelled job state: %+v", job)
	}
}

func TestLostLeaseStopsWithoutNetworkOrLocalMutation(t *testing.T) {
	fixture := newDownloadFixture(t, []byte("payload"), 2)
	backend := newFakeDownloadBackend(fixture)
	options := downloadTestOptions(1)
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
	if _, statErr := os.Lstat(fixture.temporary); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("lost worker created a temporary file: %v", statErr)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.headCalls != 0 || len(backend.getCalls) != 0 {
		t.Fatalf(
			"lost worker used the backend: HEAD=%d GET=%+v",
			backend.headCalls,
			backend.getCalls,
		)
	}
}

type fakeDownloadBackend struct {
	mu sync.Mutex

	source  objectstore.ObjectInfo
	content []byte

	headCalls        int
	getCalls         map[int]int
	active           int
	maxActive        int
	delay            time.Duration
	shortFailures    map[int]int
	temporaryErrors  map[int]int
	permanentFailure int
	afterGet         func(int)
	totalGetCalls    int
	partSize         int64
}

func newFakeDownloadBackend(fixture downloadFixture) *fakeDownloadBackend {
	return &fakeDownloadBackend{
		source:          fixture.source,
		content:         append([]byte(nil), fixture.content...),
		getCalls:        make(map[int]int),
		shortFailures:   make(map[int]int),
		temporaryErrors: make(map[int]int),
		partSize:        fixture.plan.PartSizeBytes,
	}
}

func (b *fakeDownloadBackend) HeadObject(
	_ context.Context,
	req objectstore.HeadObjectRequest,
) (objectstore.ObjectInfo, error) {
	if err := req.Validate(); err != nil {
		return objectstore.ObjectInfo{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.headCalls++
	if req.Object != b.source.Object {
		return objectstore.ObjectInfo{}, downloadBackendError(
			"head object",
			objectstore.ErrorNotFound,
		)
	}
	return b.source, nil
}

func (b *fakeDownloadBackend) GetObjectRange(
	ctx context.Context,
	req objectstore.GetObjectRangeRequest,
) (io.ReadCloser, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	if req.Object != b.source.Object ||
		req.IfMatch != b.source.ETag ||
		req.Range.EndInclusive >= int64(len(b.content)) {
		b.mu.Unlock()
		return nil, downloadBackendError("get object range", objectstore.ErrorConflict)
	}
	partNumber := int(req.Range.Start/b.partSize) + 1
	b.getCalls[partNumber]++
	b.totalGetCalls++
	call := b.totalGetCalls
	b.active++
	if b.active > b.maxActive {
		b.maxActive = b.active
	}
	delay := b.delay
	short := b.shortFailures[partNumber] > 0
	if short {
		b.shortFailures[partNumber]--
	}
	temporary := b.temporaryErrors[partNumber] > 0
	if temporary {
		b.temporaryErrors[partNumber]--
	}
	permanent := b.permanentFailure == partNumber
	afterGet := b.afterGet
	start := req.Range.Start
	end := req.Range.EndInclusive + 1
	body := append([]byte(nil), b.content[start:end]...)
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.active--
		b.mu.Unlock()
	}()

	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if temporary {
		return nil, downloadBackendError("get object range", objectstore.ErrorTemporary)
	}
	if permanent {
		return nil, downloadBackendError("get object range", objectstore.ErrorPermissionDenied)
	}
	if short && len(body) > 0 {
		body = body[:len(body)-1]
	}
	if afterGet != nil {
		afterGet(call)
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

func (b *fakeDownloadBackend) PutObject(
	context.Context,
	objectstore.PutObjectRequest,
) (objectstore.PutObjectResult, error) {
	return objectstore.PutObjectResult{}, errors.New("unexpected PutObject call")
}

func (b *fakeDownloadBackend) CreateMultipartUpload(
	context.Context,
	objectstore.CreateMultipartUploadRequest,
) (objectstore.CreateMultipartUploadResult, error) {
	return objectstore.CreateMultipartUploadResult{}, errors.New("unexpected CreateMultipartUpload call")
}

func (b *fakeDownloadBackend) UploadPart(
	context.Context,
	objectstore.UploadPartRequest,
) (objectstore.UploadPartResult, error) {
	return objectstore.UploadPartResult{}, errors.New("unexpected UploadPart call")
}

func (b *fakeDownloadBackend) ListParts(
	context.Context,
	objectstore.ListPartsRequest,
) (objectstore.ListPartsResult, error) {
	return objectstore.ListPartsResult{}, errors.New("unexpected ListParts call")
}

func (b *fakeDownloadBackend) CompleteMultipartUpload(
	context.Context,
	objectstore.CompleteMultipartUploadRequest,
) (objectstore.CompleteMultipartUploadResult, error) {
	return objectstore.CompleteMultipartUploadResult{}, errors.New(
		"unexpected CompleteMultipartUpload call",
	)
}

func (b *fakeDownloadBackend) AbortMultipartUpload(
	context.Context,
	objectstore.AbortMultipartUploadRequest,
) error {
	return errors.New("unexpected AbortMultipartUpload call")
}

func downloadBackendError(operation string, kind objectstore.ErrorKind) error {
	return &objectstore.BackendError{
		Operation: operation,
		Kind:      kind,
		Code:      string(kind),
		Err:       errors.New("fake backend failure"),
	}
}

func downloadSHA256Base64(body []byte) string {
	sum := sha256.Sum256(body)
	return base64.StdEncoding.EncodeToString(sum[:])
}
