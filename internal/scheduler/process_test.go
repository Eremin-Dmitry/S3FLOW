package scheduler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/download"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/planner"
)

const (
	crashHelperEnv = "S3FLOW_CRASH_HELPER"
	crashBlockEnv  = "S3FLOW_CRASH_BLOCK"
	crashDBEnv     = "S3FLOW_CRASH_DB"
	crashJobEnv    = "S3FLOW_CRASH_JOB"
	crashMarkerEnv = "S3FLOW_CRASH_MARKER"
	crashSourceEnv = "S3FLOW_CRASH_SOURCE"
)

func TestDownloadRecoversAcrossProcessCrash(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process crash test relies on Unix-style file semantics")
	}

	ctx := context.Background()
	directory := t.TempDir()
	databasePath := filepath.Join(directory, "state.db")
	sourcePath := filepath.Join(directory, "remote-object.bin")
	destinationPath := filepath.Join(directory, "downloaded.bin")
	markerPath := filepath.Join(directory, "second-part.started")
	content := []byte("abcdefghijkl")
	if err := os.WriteFile(sourcePath, content, 0o600); err != nil {
		t.Fatalf("write source: %v", err)
	}

	store := openProcessTestStore(t, databasePath)
	backend := &processFileBackend{sourcePath: sourcePath}
	transferPlanner, err := planner.New(store, backend, planner.Options{
		Policy: jobs.TransferPolicy{
			PartSizeBytes:      4,
			MinConcurrency:     1,
			InitialConcurrency: 1,
			MaxConcurrency:     1,
		},
	})
	if err != nil {
		t.Fatalf("planner.New returned error: %v", err)
	}
	job, err := transferPlanner.CreateDownload(
		ctx,
		"process-test-bucket",
		"object.bin",
		destinationPath,
	)
	if err != nil {
		t.Fatalf("CreateDownload returned error: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close planning store: %v", err)
	}

	first := crashHelperCommand(databasePath, sourcePath, markerPath, job.ID, true)
	var firstOutput bytes.Buffer
	first.Stdout = &firstOutput
	first.Stderr = &firstOutput
	if err := first.Start(); err != nil {
		t.Fatalf("start crash helper: %v", err)
	}
	if err := waitForPath(markerPath, 5*time.Second); err != nil {
		_ = first.Process.Kill()
		_ = first.Wait()
		t.Fatalf("wait for second part: %v\nhelper output:\n%s", err, firstOutput.String())
	}
	if err := first.Process.Kill(); err != nil {
		t.Fatalf("kill crash helper: %v", err)
	}
	if err := first.Wait(); err == nil {
		t.Fatal("killed crash helper unexpectedly exited successfully")
	}

	crashedStore := openProcessTestStore(t, databasePath)
	crashedJob, err := crashedStore.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("find crashed job: %v", err)
	}
	crashedParts, err := crashedStore.ListTransferParts(ctx, job.ID)
	if err != nil {
		t.Fatalf("list crashed parts: %v", err)
	}
	if crashedJob.Status != jobs.StatusRunning {
		t.Fatalf("crashed job status = %s, want %s", crashedJob.Status, jobs.StatusRunning)
	}
	if len(crashedParts) != 3 ||
		crashedParts[0].Status != jobs.PartCompleted ||
		crashedParts[1].Status != jobs.PartRunning {
		t.Fatalf("unexpected durable state at crash boundary: %+v", crashedParts)
	}
	if err := crashedStore.Close(); err != nil {
		t.Fatalf("close crashed store: %v", err)
	}

	// The killed process cannot release its lease. Wait until its short lease
	// expires so a different process can fence it out and recover the job.
	time.Sleep(500 * time.Millisecond)

	second := crashHelperCommand(databasePath, sourcePath, markerPath, job.ID, false)
	var secondOutput bytes.Buffer
	second.Stdout = &secondOutput
	second.Stderr = &secondOutput
	if err := second.Run(); err != nil {
		t.Fatalf("restart helper failed: %v\nhelper output:\n%s", err, secondOutput.String())
	}

	actual, err := os.ReadFile(destinationPath)
	if err != nil {
		t.Fatalf("read recovered destination: %v", err)
	}
	if !bytes.Equal(actual, content) {
		t.Fatalf("recovered content = %q, want %q", actual, content)
	}

	recoveredStore := openProcessTestStore(t, databasePath)
	defer recoveredStore.Close()
	recoveredJob, err := recoveredStore.FindJobByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("find recovered job: %v", err)
	}
	recoveredParts, err := recoveredStore.ListTransferParts(ctx, job.ID)
	if err != nil {
		t.Fatalf("list recovered parts: %v", err)
	}
	if recoveredJob.Status != jobs.StatusCompleted {
		t.Fatalf("recovered job status = %s, want %s", recoveredJob.Status, jobs.StatusCompleted)
	}
	if recoveredJob.Progress.TransferredBytes != int64(len(content)) ||
		recoveredJob.Progress.CompletedParts != int64(len(recoveredParts)) {
		t.Fatalf("unexpected recovered progress: %+v", recoveredJob.Progress)
	}
	if recoveredParts[0].Attempts != 1 {
		t.Fatalf("already completed part was downloaded again: %+v", recoveredParts[0])
	}
	for _, part := range recoveredParts {
		if part.Status != jobs.PartCompleted {
			t.Fatalf("part %d was not completed after recovery: %+v", part.Number, part)
		}
	}
}

func TestSchedulerCrashHelper(t *testing.T) {
	if os.Getenv(crashHelperEnv) != "1" {
		return
	}
	jobID := jobs.ID(os.Getenv(crashJobEnv))
	databasePath := os.Getenv(crashDBEnv)
	sourcePath := os.Getenv(crashSourceEnv)
	markerPath := os.Getenv(crashMarkerEnv)
	block, err := strconv.ParseBool(os.Getenv(crashBlockEnv))
	if err != nil {
		t.Fatalf("parse block flag: %v", err)
	}

	store := openProcessTestStore(t, databasePath)
	defer store.Close()
	backend := &processFileBackend{
		sourcePath: sourcePath,
		markerPath: markerPath,
		block:      block,
	}
	engine, err := download.New(store, backend, download.Options{
		Concurrency:       1,
		ChecksumAlgorithm: objectstore.ChecksumSHA256,
	})
	if err != nil {
		t.Fatalf("download.New returned error: %v", err)
	}
	value, err := New(
		store,
		map[jobs.Direction]Executor{
			jobs.DirectionUpload:   engine,
			jobs.DirectionDownload: engine,
		},
		Options{
			Owner:          fmt.Sprintf("process-test-%d", os.Getpid()),
			LeaseTTL:       150 * time.Millisecond,
			RenewInterval:  50 * time.Millisecond,
			PollInterval:   10 * time.Millisecond,
			CleanupTimeout: time.Second,
		},
	)
	if err != nil {
		t.Fatalf("scheduler.New returned error: %v", err)
	}
	if err := value.Run(context.Background(), jobID); err != nil {
		t.Fatalf("scheduler.Run returned error: %v", err)
	}
}

func openProcessTestStore(t *testing.T, path string) *sqlite.Store {
	t.Helper()
	store, err := sqlite.Open(path)
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	if err := store.Init(context.Background()); err != nil {
		_ = store.Close()
		t.Fatalf("sqlite.Init returned error: %v", err)
	}
	return store
}

func crashHelperCommand(
	databasePath string,
	sourcePath string,
	markerPath string,
	jobID jobs.ID,
	block bool,
) *exec.Cmd {
	command := exec.Command(os.Args[0], "-test.run=^TestSchedulerCrashHelper$")
	command.Env = append(
		os.Environ(),
		crashHelperEnv+"=1",
		crashBlockEnv+"="+strconv.FormatBool(block),
		crashDBEnv+"="+databasePath,
		crashJobEnv+"="+string(jobID),
		crashMarkerEnv+"="+markerPath,
		crashSourceEnv+"="+sourcePath,
	)
	return command
}

func waitForPath(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s", timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type processFileBackend struct {
	sourcePath string
	markerPath string
	block      bool
}

func (b *processFileBackend) HeadObject(
	_ context.Context,
	req objectstore.HeadObjectRequest,
) (objectstore.ObjectInfo, error) {
	content, err := os.ReadFile(b.sourcePath)
	if err != nil {
		return objectstore.ObjectInfo{}, err
	}
	info, err := os.Stat(b.sourcePath)
	if err != nil {
		return objectstore.ObjectInfo{}, err
	}
	sum := sha256.Sum256(content)
	return objectstore.ObjectInfo{
		Object:        req.Object,
		ContentLength: int64(len(content)),
		ETag:          fmt.Sprintf("%q", fmt.Sprintf("%x", sum[:])),
		LastModified:  info.ModTime().UTC(),
		Checksum: objectstore.Checksum{
			Algorithm: objectstore.ChecksumSHA256,
			Value:     base64.StdEncoding.EncodeToString(sum[:]),
		},
		ChecksumType: objectstore.ChecksumTypeFullObject,
	}, nil
}

func (b *processFileBackend) GetObjectRange(
	ctx context.Context,
	req objectstore.GetObjectRangeRequest,
) (io.ReadCloser, error) {
	if b.block && req.Range.Start >= 4 {
		if err := os.WriteFile(b.markerPath, []byte("started"), 0o600); err != nil {
			return nil, err
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	content, err := os.ReadFile(b.sourcePath)
	if err != nil {
		return nil, err
	}
	start := req.Range.Start
	end := req.Range.EndInclusive + 1
	if start < 0 || end < start || end > int64(len(content)) {
		return nil, errors.New("requested range is outside source")
	}
	return io.NopCloser(bytes.NewReader(content[start:end])), nil
}

func (b *processFileBackend) PutObject(
	context.Context,
	objectstore.PutObjectRequest,
) (objectstore.PutObjectResult, error) {
	return objectstore.PutObjectResult{}, errors.New("unexpected PutObject")
}

func (b *processFileBackend) CreateMultipartUpload(
	context.Context,
	objectstore.CreateMultipartUploadRequest,
) (objectstore.CreateMultipartUploadResult, error) {
	return objectstore.CreateMultipartUploadResult{}, errors.New("unexpected CreateMultipartUpload")
}

func (b *processFileBackend) UploadPart(
	context.Context,
	objectstore.UploadPartRequest,
) (objectstore.UploadPartResult, error) {
	return objectstore.UploadPartResult{}, errors.New("unexpected UploadPart")
}

func (b *processFileBackend) ListParts(
	context.Context,
	objectstore.ListPartsRequest,
) (objectstore.ListPartsResult, error) {
	return objectstore.ListPartsResult{}, errors.New("unexpected ListParts")
}

func (b *processFileBackend) CompleteMultipartUpload(
	context.Context,
	objectstore.CompleteMultipartUploadRequest,
) (objectstore.CompleteMultipartUploadResult, error) {
	return objectstore.CompleteMultipartUploadResult{}, errors.New("unexpected CompleteMultipartUpload")
}

func (b *processFileBackend) AbortMultipartUpload(
	context.Context,
	objectstore.AbortMultipartUploadRequest,
) error {
	return errors.New("unexpected AbortMultipartUpload")
}
