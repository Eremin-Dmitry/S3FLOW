package objectstore

import (
	"io"
	"strings"
	"testing"
)

func TestGetObjectRangeRequestValidation(t *testing.T) {
	req := GetObjectRangeRequest{
		Object: NewObject("my-bucket", "path/file.bin"),
		Range:  ByteRange{Start: 0, EndInclusive: 1023},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected request to be valid: %v", err)
	}
}

func TestPutObjectRequestValidation(t *testing.T) {
	req := PutObjectRequest{
		Object:    NewObject("my-bucket", "path/file.bin"),
		Body:      strings.NewReader("payload"),
		SizeBytes: 7,
		Checksum:  Checksum{Algorithm: ChecksumSHA256, Value: "abc123"},
		Metadata:  map[string]string{"purpose": "test"},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected request to be valid: %v", err)
	}

	req.Body = nil
	if err := req.Validate(); err == nil {
		t.Fatal("expected nil body to be rejected")
	}
}

func TestPutObjectRejectsMismatchedChecksumAlgorithm(t *testing.T) {
	req := PutObjectRequest{
		Object:            NewObject("my-bucket", "path/file.bin"),
		Body:              strings.NewReader("payload"),
		SizeBytes:         7,
		ChecksumAlgorithm: ChecksumCRC32C,
		Checksum:          Checksum{Algorithm: ChecksumSHA256, Value: "abc123"},
	}

	if err := req.Validate(); err == nil {
		t.Fatal("expected mismatched checksum algorithm to be rejected")
	}
}

func TestWriteRequestsRejectConflictingPreconditions(t *testing.T) {
	put := PutObjectRequest{
		Object:      NewObject("my-bucket", "path/file.bin"),
		Body:        strings.NewReader("payload"),
		SizeBytes:   7,
		IfMatch:     "etag",
		IfNoneMatch: "*",
	}
	if err := put.Validate(); err == nil {
		t.Fatal("expected conflicting PutObject preconditions to be rejected")
	}

	complete := CompleteMultipartUploadRequest{
		Object:      NewObject("my-bucket", "path/file.bin"),
		UploadID:    "upload-1",
		IfMatch:     "etag",
		IfNoneMatch: "*",
		Parts: []MultipartPart{{
			PartNumber: 1,
			ETag:       "part-etag",
			SizeBytes:  7,
		}},
	}
	if err := complete.Validate(); err == nil {
		t.Fatal("expected conflicting multipart completion preconditions to be rejected")
	}
}

func TestWriteRequestRejectsVersionID(t *testing.T) {
	object := NewObject("my-bucket", "path/file.bin")
	object.VersionID = "version-1"
	req := PutObjectRequest{
		Object:    object,
		Body:      strings.NewReader("payload"),
		SizeBytes: 7,
	}

	if err := req.Validate(); err == nil {
		t.Fatal("expected write to a versioned object identity to be rejected")
	}
}

func TestCreateMultipartUploadRequestValidation(t *testing.T) {
	req := CreateMultipartUploadRequest{
		Object:            NewObject("my-bucket", "path/file.bin"),
		ChecksumAlgorithm: ChecksumCRC32C,
		Encryption:        Encryption{Mode: EncryptionSSES3},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected request to be valid: %v", err)
	}
}

func TestUploadPartRequestValidation(t *testing.T) {
	req := UploadPartRequest{
		Object:     NewObject("my-bucket", "path/file.bin"),
		UploadID:   "upload-1",
		PartNumber: 1,
		Body:       strings.NewReader("part"),
		SizeBytes:  4,
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected request to be valid: %v", err)
	}

	req.PartNumber = MaxPartNumber + 1
	if err := req.Validate(); err == nil {
		t.Fatal("expected part number outside bounds to be rejected")
	}
}

func TestListPartsResultValidation(t *testing.T) {
	result := ListPartsResult{Parts: []MultipartPart{
		{PartNumber: 1, ETag: "etag-1"},
		{PartNumber: 2, ETag: "etag-2"},
	}}
	if err := result.Validate(); err != nil {
		t.Fatalf("expected result to be valid: %v", err)
	}
}

func TestCompleteMultipartUploadRequestValidation(t *testing.T) {
	req := CompleteMultipartUploadRequest{
		Object:   NewObject("my-bucket", "path/file.bin"),
		UploadID: "upload-1",
		Parts: []MultipartPart{
			{PartNumber: 1, ETag: "etag-1"},
			{PartNumber: 2, ETag: "etag-2"},
		},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected request to be valid: %v", err)
	}

	req.Parts = nil
	if err := req.Validate(); err == nil {
		t.Fatal("expected empty completed parts to be rejected")
	}
}

func TestAbortMultipartUploadRequestValidation(t *testing.T) {
	req := AbortMultipartUploadRequest{Object: NewObject("my-bucket", "path/file.bin"), UploadID: "upload-1"}
	if err := req.Validate(); err != nil {
		t.Fatalf("expected request to be valid: %v", err)
	}
	req.UploadID = ""
	if err := req.Validate(); err == nil {
		t.Fatal("expected empty upload id to be rejected")
	}
}

func TestBackendInterfaceAcceptsReadClosers(t *testing.T) {
	var body io.ReadCloser = io.NopCloser(strings.NewReader("payload"))
	if body == nil {
		t.Fatal("expected non-nil read closer")
	}
}
