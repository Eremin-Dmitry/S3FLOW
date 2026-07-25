package jobs

import (
	"strings"
	"testing"
	"time"
)

func TestNewIDReturnsPrefixedRandomID(t *testing.T) {
	first, err := NewID()
	if err != nil {
		t.Fatalf("NewID returned error: %v", err)
	}
	second, err := NewID()
	if err != nil {
		t.Fatalf("NewID returned error: %v", err)
	}
	if !strings.HasPrefix(string(first), "job_") {
		t.Fatalf("expected job_ prefix, got %q", first)
	}
	if first == second {
		t.Fatalf("expected different ids, got %q", first)
	}
}

func TestNewTransferJobCreatesPendingUpload(t *testing.T) {
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_test",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("bucket", "key/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	if job.Status != StatusPending {
		t.Fatalf("expected pending status, got %q", job.Status)
	}
	if job.Policy.InitialConcurrency != DefaultInitialConcurrency {
		t.Fatalf("expected default policy, got %+v", job.Policy)
	}
}

func TestNewTransferJobRejectsInvalidUploadLocations(t *testing.T) {
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	_, err := NewTransferJob(
		"job_test",
		DirectionUpload,
		S3Object("bucket", "key"),
		LocalPath("/tmp/destination.bin"),
		now,
	)
	if err == nil {
		t.Fatal("expected invalid upload locations to be rejected")
	}
}

func TestDownloadJobRequiresS3SourceAndLocalDestination(t *testing.T) {
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_test",
		DirectionDownload,
		S3Object("bucket", "key/source.bin"),
		LocalPath("/tmp/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	if job.Direction != DirectionDownload {
		t.Fatalf("expected download direction, got %q", job.Direction)
	}
}

func TestTransferPolicyValidation(t *testing.T) {
	policy := DefaultTransferPolicy()
	policy.InitialConcurrency = policy.MaxConcurrency + 1

	if err := policy.Validate(); err == nil {
		t.Fatal("expected initial concurrency outside bounds to be rejected")
	}
}

func TestProgressValidation(t *testing.T) {
	progress := Progress{TotalBytes: 100, TransferredBytes: 101}
	if err := progress.Validate(); err == nil {
		t.Fatal("expected impossible progress to be rejected")
	}
}

func TestFailedJobValidationRequiresFailureReason(t *testing.T) {
	job, err := NewTransferJob(
		"job_test",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("bucket", "key/source.bin"),
		time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Status = StatusFailed

	if err := job.Validate(); err == nil {
		t.Fatal("expected failed job without failure reason to be rejected")
	}
}
