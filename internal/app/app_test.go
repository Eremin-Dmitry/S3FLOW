package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/planner"
)

func TestRunHelp(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := Run([]string{"help"}, &stdout, &stderr, build.Info{Version: "test"})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "adaptive S3 transfer client") {
		t.Fatalf("expected help output, got %q", stdout.String())
	}
}

func TestRunVersion(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := Run([]string{"version"}, &stdout, &stderr, build.Info{
		Version: "1.2.3",
		Commit:  "abc123",
		Date:    "2026-07-14",
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "s3flow 1.2.3") {
		t.Fatalf("expected version output, got %q", stdout.String())
	}
}

func TestRunDoctorInitializesStateDatabase(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	t.Setenv("S3FLOW_STATE_DIR", t.TempDir())

	err := Run([]string{"doctor"}, &stdout, &stderr, build.Info{Version: "test"})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "state db:") {
		t.Fatalf("expected state database output, got %q", stdout.String())
	}
}

func TestUploadAndJobInspectionCommandsRunEndToEnd(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("S3FLOW_STATE_DIR", stateDir)
	sourcePath := filepath.Join(t.TempDir(), "source.bin")
	content := []byte("upload payload")
	if err := os.WriteFile(sourcePath, content, 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	backend := newAppBackend()
	loader := func(context.Context, config.Config) (objectstore.Backend, error) {
		return backend, nil
	}
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := runContext(
		context.Background(),
		[]string{"upload", sourcePath, "s3://my-bucket/path/file.bin"},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		loader,
	)
	if err != nil {
		t.Fatalf("upload command returned error: %v\nstderr: %s", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "created upload job") ||
		!strings.Contains(stdout.String(), "completed") {
		t.Fatalf("unexpected upload output: %q", stdout.String())
	}
	backend.mu.Lock()
	stored := append([]byte(nil), backend.objects["my-bucket/path/file.bin"].body...)
	backend.mu.Unlock()
	if !bytes.Equal(stored, content) {
		t.Fatalf("uploaded content mismatch: %q", stored)
	}

	stdout.Reset()
	err = runContext(
		context.Background(),
		[]string{"jobs", "list", "--json"},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		func(context.Context, config.Config) (objectstore.Backend, error) {
			t.Fatal("jobs list unexpectedly loaded AWS backend")
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("jobs list returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), `"status": "completed"`) ||
		!strings.Contains(stdout.String(), `"direction": "upload"`) {
		t.Fatalf("unexpected jobs list JSON: %s", stdout.String())
	}
}

func TestDownloadCommandRunsEndToEnd(t *testing.T) {
	t.Setenv("S3FLOW_STATE_DIR", t.TempDir())
	backend := newAppBackend()
	content := []byte("download payload")
	backend.setObject("my-bucket/path/file.bin", content)
	destination := filepath.Join(t.TempDir(), "destination.bin")
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := runContext(
		context.Background(),
		[]string{"download", "s3://my-bucket/path/file.bin", destination},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		func(context.Context, config.Config) (objectstore.Backend, error) {
			return backend, nil
		},
	)
	if err != nil {
		t.Fatalf("download command returned error: %v\nstderr: %s", err, stderr.String())
	}
	actual, err := os.ReadFile(destination)
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	if !bytes.Equal(actual, content) {
		t.Fatalf("downloaded content mismatch: %q", actual)
	}
}

func TestTUIOnceRendersPersistedJobsWithoutLoadingBackend(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("S3FLOW_STATE_DIR", stateDir)
	backend := newAppBackend()
	job := createPlannedAppUpload(t, stateDir, backend)
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := runContext(
		context.Background(),
		[]string{"tui", "--once", "--no-color"},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		func(context.Context, config.Config) (objectstore.Backend, error) {
			t.Fatal("one-shot TUI unexpectedly loaded AWS backend")
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("tui --once returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "s3flow transfers") ||
		!strings.Contains(stdout.String(), string(job.ID)[:8]) ||
		!strings.Contains(stdout.String(), "pending") {
		t.Fatalf("unexpected TUI output:\n%s", stdout.String())
	}
}

func TestAttachStoppedSessionIncludesAdaptiveTelemetry(t *testing.T) {
	stateDir := t.TempDir()
	cfg, err := config.Load(map[string]string{"S3FLOW_STATE_DIR": stateDir})
	if err != nil {
		t.Fatalf("config.Load returned error: %v", err)
	}
	backend := newAppBackend()
	job := createPlannedAppUpload(t, stateDir, backend)
	store, err := sqlite.Open(cfg.StateDBPath())
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	defer store.Close()
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("store.Init returned error: %v", err)
	}
	registry, err := session.NewRegistry(stateDir)
	if err != nil {
		t.Fatalf("session.NewRegistry returned error: %v", err)
	}
	now := time.Now().UTC()
	if _, err := registry.Prepare(context.Background(), job.ID, now); err != nil {
		t.Fatalf("Prepare returned error: %v", err)
	}
	if _, err := registry.MarkRunning(context.Background(), job, 42, now); err != nil {
		t.Fatalf("MarkRunning returned error: %v", err)
	}
	telemetry := adaptive.Snapshot{
		TransferID:         string(job.ID),
		Current:            3,
		Min:                1,
		Max:                8,
		SuccessfulTasks:    2,
		TransferredBytes:   7,
		EWMALatency:        time.Second,
		EWMABytesPerSecond: 7,
	}
	if _, err := registry.UpdateAdaptive(context.Background(), job.ID, telemetry, now); err != nil {
		t.Fatalf("UpdateAdaptive returned error: %v", err)
	}
	if _, err := registry.Finish(context.Background(), job, nil, now); err != nil {
		t.Fatalf("Finish returned error: %v", err)
	}

	var output bytes.Buffer
	if err := runAttachCommand(
		context.Background(),
		[]string{"--json", string(job.ID)},
		&output,
		cfg,
		store,
	); err != nil {
		t.Fatalf("runAttachCommand returned error: %v", err)
	}
	if !strings.Contains(output.String(), `"adaptive"`) ||
		!strings.Contains(output.String(), `"current": 3`) {
		t.Fatalf("attach fallback omitted adaptive telemetry:\n%s", output.String())
	}
}

func TestInterruptedUploadPausesAndResumeCompletes(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("S3FLOW_STATE_DIR", stateDir)
	sourcePath := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(sourcePath, []byte("payload"), 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	backend := newAppBackend()
	backend.blockPut = true
	backend.putStarted = make(chan struct{})
	loader := func(context.Context, config.Config) (objectstore.Backend, error) {
		return backend, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	result := make(chan error, 1)
	go func() {
		result <- runContext(
			ctx,
			[]string{"upload", sourcePath, "s3://my-bucket/path/file.bin"},
			&stdout,
			&stderr,
			build.Info{Version: "test"},
			loader,
		)
	}()
	<-backend.putStarted
	cancel()
	err := <-result
	if ExitCode(err) != ExitInterrupted {
		t.Fatalf("expected interrupted exit code, got code=%d err=%v", ExitCode(err), err)
	}

	store, err := sqlite.Open(filepath.Join(stateDir, "s3flow.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	if err := store.Init(context.Background()); err != nil {
		_ = store.Close()
		t.Fatalf("Init returned error: %v", err)
	}
	listed, err := store.ListJobs(context.Background(), jobs.ListFilter{})
	if err != nil {
		_ = store.Close()
		t.Fatalf("ListJobs returned error: %v", err)
	}
	if len(listed) != 1 || listed[0].Status != jobs.StatusPaused {
		_ = store.Close()
		t.Fatalf("interrupted upload was not paused: %+v", listed)
	}
	jobID := listed[0].ID
	if err := store.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	backend.mu.Lock()
	backend.blockPut = false
	backend.mu.Unlock()
	stdout.Reset()
	err = runContext(
		context.Background(),
		[]string{"resume", string(jobID)},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		loader,
	)
	if err != nil {
		t.Fatalf("resume returned error: %v\nstderr: %s", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "completed") {
		t.Fatalf("resume did not report completion: %q", stdout.String())
	}
}

func TestStableExitCodes(t *testing.T) {
	if code := ExitCode(usageError("bad usage")); code != ExitUsage {
		t.Fatalf("usage exit code = %d", code)
	}
	if code := ExitCode(jobs.ErrNotFound); code != ExitNotFound {
		t.Fatalf("not found exit code = %d", code)
	}
	if code := ExitCode(jobs.ErrLeaseHeld); code != ExitConflict {
		t.Fatalf("conflict exit code = %d", code)
	}
	if code := ExitCode(context.Canceled); code != ExitInterrupted {
		t.Fatalf("interrupted exit code = %d", code)
	}
}

func TestPauseAndCancelCommandsFinalizePlannedJob(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("S3FLOW_STATE_DIR", stateDir)
	backend := newAppBackend()
	job := createPlannedAppUpload(t, stateDir, backend)
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := runContext(
		context.Background(),
		[]string{"pause", string(job.ID)},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		func(context.Context, config.Config) (objectstore.Backend, error) {
			t.Fatal("pause unexpectedly loaded AWS backend")
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("pause returned error: %v", err)
	}
	stdout.Reset()
	err = runContext(
		context.Background(),
		[]string{"cancel", string(job.ID)},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		func(context.Context, config.Config) (objectstore.Backend, error) {
			return backend, nil
		},
	)
	if err != nil {
		t.Fatalf("cancel returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "cancelled") {
		t.Fatalf("cancel did not report final state: %q", stdout.String())
	}
	stored := findAppJob(t, stateDir, job.ID)
	if stored.Status != jobs.StatusCancelled {
		t.Fatalf("cancel did not finalize job: %+v", stored)
	}
}

func TestRetryCommandRunsFailedJob(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("S3FLOW_STATE_DIR", stateDir)
	backend := newAppBackend()
	job := createPlannedAppUpload(t, stateDir, backend)
	store, err := sqlite.Open(filepath.Join(stateDir, "s3flow.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	if err := store.Init(context.Background()); err != nil {
		_ = store.Close()
		t.Fatalf("Init returned error: %v", err)
	}
	now := time.Now().UTC()
	if err := job.Fail(now, "injected failure"); err != nil {
		_ = store.Close()
		t.Fatalf("Fail returned error: %v", err)
	}
	if _, err := store.SaveJob(context.Background(), job, job.Revision); err != nil {
		_ = store.Close()
		t.Fatalf("SaveJob returned error: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err = runContext(
		context.Background(),
		[]string{"retry", string(job.ID)},
		&stdout,
		&stderr,
		build.Info{Version: "test"},
		func(context.Context, config.Config) (objectstore.Backend, error) {
			return backend, nil
		},
	)
	if err != nil {
		t.Fatalf("retry returned error: %v\nstderr: %s", err, stderr.String())
	}
	stored := findAppJob(t, stateDir, job.ID)
	if stored.Status != jobs.StatusCompleted {
		t.Fatalf("retry did not complete job: %+v", stored)
	}
}

func createPlannedAppUpload(
	t *testing.T,
	stateDir string,
	backend objectstore.Backend,
) jobs.Job {
	t.Helper()
	sourcePath := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(sourcePath, []byte("payload"), 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	store, err := sqlite.Open(filepath.Join(stateDir, "s3flow.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	if err := store.Init(context.Background()); err != nil {
		_ = store.Close()
		t.Fatalf("Init returned error: %v", err)
	}
	transferPlanner, err := planner.New(store, backend, planner.DefaultOptions())
	if err != nil {
		_ = store.Close()
		t.Fatalf("planner.New returned error: %v", err)
	}
	job, err := transferPlanner.CreateUpload(
		context.Background(),
		sourcePath,
		"my-bucket",
		"path/file.bin",
	)
	if err != nil {
		_ = store.Close()
		t.Fatalf("CreateUpload returned error: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	return job
}

func findAppJob(t *testing.T, stateDir string, id jobs.ID) jobs.Job {
	t.Helper()
	store, err := sqlite.Open(filepath.Join(stateDir, "s3flow.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	defer store.Close()
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	job, err := store.FindJobByID(context.Background(), id)
	if err != nil {
		t.Fatalf("FindJobByID returned error: %v", err)
	}
	return job
}

type appObject struct {
	info objectstore.ObjectInfo
	body []byte
}

type appBackend struct {
	mu sync.Mutex

	objects    map[string]*appObject
	blockPut   bool
	putStarted chan struct{}
	putOnce    sync.Once
}

func newAppBackend() *appBackend {
	return &appBackend{objects: make(map[string]*appObject)}
}

func (b *appBackend) setObject(key string, body []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	object := splitAppObject(key)
	b.objects[key] = &appObject{
		info: objectstore.ObjectInfo{
			Object:        object,
			ContentLength: int64(len(body)),
			ETag:          `"etag"`,
			LastModified:  time.Now().UTC(),
			Checksum: objectstore.Checksum{
				Algorithm: objectstore.ChecksumSHA256,
				Value:     appSHA256(body),
			},
			ChecksumType: objectstore.ChecksumTypeFullObject,
		},
		body: append([]byte(nil), body...),
	}
}

func (b *appBackend) HeadObject(
	_ context.Context,
	request objectstore.HeadObjectRequest,
) (objectstore.ObjectInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	value := b.objects[appObjectKey(request.Object)]
	if value == nil {
		return objectstore.ObjectInfo{}, appBackendError(objectstore.ErrorNotFound)
	}
	result := value.info
	result.Object = request.Object
	return result, nil
}

func (b *appBackend) GetObjectRange(
	_ context.Context,
	request objectstore.GetObjectRangeRequest,
) (io.ReadCloser, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	value := b.objects[appObjectKey(request.Object)]
	if value == nil || request.IfMatch != value.info.ETag {
		return nil, appBackendError(objectstore.ErrorConflict)
	}
	return io.NopCloser(bytes.NewReader(
		value.body[request.Range.Start : request.Range.EndInclusive+1],
	)), nil
}

func (b *appBackend) PutObject(
	ctx context.Context,
	request objectstore.PutObjectRequest,
) (objectstore.PutObjectResult, error) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		return objectstore.PutObjectResult{}, err
	}
	b.mu.Lock()
	block := b.blockPut
	started := b.putStarted
	b.mu.Unlock()
	if started != nil {
		b.putOnce.Do(func() { close(started) })
	}
	if block {
		<-ctx.Done()
		return objectstore.PutObjectResult{}, ctx.Err()
	}
	result := objectstore.PutObjectResult{
		ETag:     `"uploaded-etag"`,
		Checksum: request.Checksum,
	}
	b.mu.Lock()
	b.objects[appObjectKey(request.Object)] = &appObject{
		info: objectstore.ObjectInfo{
			Object:        request.Object,
			ContentLength: int64(len(body)),
			ETag:          result.ETag,
			LastModified:  time.Now().UTC(),
			Checksum:      request.Checksum,
			ChecksumType:  objectstore.ChecksumTypeFullObject,
			Metadata:      request.Metadata,
		},
		body: append([]byte(nil), body...),
	}
	b.mu.Unlock()
	return result, nil
}

func (b *appBackend) CreateMultipartUpload(
	context.Context,
	objectstore.CreateMultipartUploadRequest,
) (objectstore.CreateMultipartUploadResult, error) {
	return objectstore.CreateMultipartUploadResult{}, errors.New(
		"unexpected CreateMultipartUpload call",
	)
}

func (b *appBackend) UploadPart(
	context.Context,
	objectstore.UploadPartRequest,
) (objectstore.UploadPartResult, error) {
	return objectstore.UploadPartResult{}, errors.New("unexpected UploadPart call")
}

func (b *appBackend) ListParts(
	context.Context,
	objectstore.ListPartsRequest,
) (objectstore.ListPartsResult, error) {
	return objectstore.ListPartsResult{}, errors.New("unexpected ListParts call")
}

func (b *appBackend) CompleteMultipartUpload(
	context.Context,
	objectstore.CompleteMultipartUploadRequest,
) (objectstore.CompleteMultipartUploadResult, error) {
	return objectstore.CompleteMultipartUploadResult{}, errors.New(
		"unexpected CompleteMultipartUpload call",
	)
}

func (b *appBackend) AbortMultipartUpload(
	context.Context,
	objectstore.AbortMultipartUploadRequest,
) error {
	return errors.New("unexpected AbortMultipartUpload call")
}

func appBackendError(kind objectstore.ErrorKind) error {
	return &objectstore.BackendError{
		Operation: "fake backend",
		Kind:      kind,
		Err:       errors.New("fake failure"),
	}
}

func appObjectKey(object objectstore.Object) string {
	return object.Bucket + "/" + object.Key
}

func splitAppObject(key string) objectstore.Object {
	bucket, objectKey, _ := strings.Cut(key, "/")
	return objectstore.NewObject(bucket, objectKey)
}

func appSHA256(body []byte) string {
	sum := sha256.Sum256(body)
	return base64.StdEncoding.EncodeToString(sum[:])
}
