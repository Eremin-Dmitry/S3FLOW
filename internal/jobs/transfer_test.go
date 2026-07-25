package jobs

import (
	"math"
	"testing"
	"time"
)

func TestNewUploadTransferPlanCreatesDeterministicParts(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_plan_upload",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("my-bucket", "path/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Policy.PartSizeBytes = 4
	source := LocalFileIdentity(job.Source, 10, now.Add(-time.Minute))
	destination := MissingEndpoint(job.Destination)

	plan, parts, err := NewTransferPlan(job, source, destination, "", now.Add(time.Second))
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	if plan.TotalBytes != 10 || plan.PartSizeBytes != 4 || plan.PartCount != 3 {
		t.Fatalf("unexpected transfer plan: %+v", plan)
	}
	expected := []struct {
		offset int64
		size   int64
	}{
		{offset: 0, size: 4},
		{offset: 4, size: 4},
		{offset: 8, size: 2},
	}
	for index, want := range expected {
		if parts[index].Number != index+1 ||
			parts[index].OffsetBytes != want.offset ||
			parts[index].SizeBytes != want.size ||
			parts[index].Status != PartPending {
			t.Fatalf("unexpected part %d: %+v", index+1, parts[index])
		}
	}
}

func TestNewDownloadTransferPlanRequiresSeparateTemporaryPath(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_plan_download",
		DirectionDownload,
		S3Object("my-bucket", "path/source.bin"),
		LocalPath("/tmp/destination.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	source := S3ObjectIdentity(job.Source, 10, now.Add(-time.Minute), "etag", "version-1")
	destination := MissingEndpoint(job.Destination)

	if _, _, err := NewTransferPlan(
		job,
		source,
		destination,
		job.Destination.Path,
		now.Add(time.Second),
	); err == nil {
		t.Fatal("expected destination path to be rejected as temporary path")
	}
	if _, _, err := NewTransferPlan(
		job,
		source,
		destination,
		"/var/tmp/.destination.bin.s3flow-part",
		now.Add(time.Second),
	); err == nil {
		t.Fatal("expected temporary path in another directory to be rejected")
	}

	plan, _, err := NewTransferPlan(
		job,
		source,
		destination,
		"/tmp/.destination.bin.s3flow-part",
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	if plan.TemporaryLocalPath == "" {
		t.Fatal("expected download temporary path")
	}
}

func TestTransferPlanAdjustsPartSizeToMaximumPartCount(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_large_plan",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("my-bucket", "path/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Policy.PartSizeBytes = 1
	source := LocalFileIdentity(job.Source, MaxTransferParts+1, now.Add(-time.Minute))

	plan, parts, err := NewTransferPlan(
		job,
		source,
		MissingEndpoint(job.Destination),
		"",
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	if plan.PartCount > MaxTransferParts || len(parts) != plan.PartCount {
		t.Fatalf("part limit was not enforced: plan=%+v parts=%d", plan, len(parts))
	}
	if plan.PartSizeBytes != 2 {
		t.Fatalf("expected adjusted part size 2, got %d", plan.PartSizeBytes)
	}
}

func TestTransferPlanHandlesMaximumObjectSizeWithoutPartCountOverflow(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_maximum_size_plan",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("my-bucket", "path/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Policy.PartSizeBytes = 1

	plan, parts, err := NewTransferPlan(
		job,
		LocalFileIdentity(job.Source, math.MaxInt64, now.Add(-time.Minute)),
		MissingEndpoint(job.Destination),
		"",
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	if plan.PartCount != MaxTransferParts || len(parts) != MaxTransferParts {
		t.Fatalf("expected %d parts, got plan=%d parts=%d", MaxTransferParts, plan.PartCount, len(parts))
	}
	last := parts[len(parts)-1]
	if last.OffsetBytes+last.SizeBytes != math.MaxInt64 {
		t.Fatalf("parts do not cover the maximum object size: last=%+v", last)
	}
}

func TestTransferPlanRepresentsEmptyObjectAsOnePart(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_empty_plan",
		DirectionUpload,
		LocalPath("/tmp/empty.bin"),
		S3Object("my-bucket", "empty.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}

	plan, parts, err := NewTransferPlan(
		job,
		LocalFileIdentity(job.Source, 0, now.Add(-time.Minute)),
		MissingEndpoint(job.Destination),
		"",
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("NewTransferPlan returned error: %v", err)
	}
	if plan.PartCount != 1 || len(parts) != 1 || parts[0].SizeBytes != 0 {
		t.Fatalf("unexpected empty-object plan: plan=%+v parts=%+v", plan, parts)
	}
}

func TestTransferPlanRejectsIdentityForDifferentLocation(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	job, err := NewTransferJob(
		"job_identity_mismatch",
		DirectionUpload,
		LocalPath("/tmp/source.bin"),
		S3Object("my-bucket", "path/source.bin"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}

	_, _, err = NewTransferPlan(
		job,
		LocalFileIdentity(LocalPath("/tmp/other.bin"), 10, now.Add(-time.Minute)),
		MissingEndpoint(job.Destination),
		"",
		now.Add(time.Second),
	)
	if err == nil {
		t.Fatal("expected mismatched source identity to be rejected")
	}
}

func TestTransferPartStatusValidation(t *testing.T) {
	now := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	part := TransferPart{
		JobID:       "job_part",
		Number:      1,
		OffsetBytes: 0,
		SizeBytes:   10,
		Status:      PartCompleted,
		Attempts:    1,
		ETag:        "etag",
		UpdatedAt:   now,
	}
	if err := part.Validate(); err != nil {
		t.Fatalf("expected completed part to be valid: %v", err)
	}
	part.Status = PartFailed
	part.LastError = "network timeout"
	if err := part.Validate(); err == nil {
		t.Fatal("expected failed part with completed results to be rejected")
	}
	part.ETag = ""
	if err := part.Validate(); err != nil {
		t.Fatalf("expected failed part with only an error to be valid: %v", err)
	}
}

func TestCompletedTransferPartIsTerminal(t *testing.T) {
	if CanTransitionPart(PartCompleted, PartRunning) {
		t.Fatal("expected completed part to be terminal")
	}
	if !CanTransitionPart(PartFailed, PartRunning) {
		t.Fatal("expected failed part to be retryable")
	}
}
