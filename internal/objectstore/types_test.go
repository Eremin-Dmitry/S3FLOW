package objectstore

import (
	"strings"
	"testing"
	"time"
)

func TestObjectValidateAndURI(t *testing.T) {
	object := NewObject("my-bucket", "path/file.bin")
	if err := object.Validate(); err != nil {
		t.Fatalf("Validate returned error: %v", err)
	}
	if object.URI() != "s3://my-bucket/path/file.bin" {
		t.Fatalf("unexpected URI: %q", object.URI())
	}
}

func TestByteRangeHeaderValue(t *testing.T) {
	rangeSpec := ByteRange{Start: 10, EndInclusive: 99}
	if err := rangeSpec.Validate(); err != nil {
		t.Fatalf("Validate returned error: %v", err)
	}
	if rangeSpec.HeaderValue() != "bytes=10-99" {
		t.Fatalf("unexpected range header: %q", rangeSpec.HeaderValue())
	}
}

func TestByteRangeRejectsInvalidRange(t *testing.T) {
	if err := (ByteRange{Start: 10, EndInclusive: 9}).Validate(); err == nil {
		t.Fatal("expected invalid byte range to be rejected")
	}
}

func TestChecksumValidation(t *testing.T) {
	valid := Checksum{Algorithm: ChecksumSHA256, Value: "abc123"}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected checksum to be valid: %v", err)
	}
	invalid := Checksum{Algorithm: ChecksumSHA256}
	if err := invalid.Validate(); err == nil {
		t.Fatal("expected checksum without value to be rejected")
	}
}

func TestEncryptionValidation(t *testing.T) {
	valid := Encryption{Mode: EncryptionSSEKMS, KMSKeyID: "alias/s3flow"}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected SSE-KMS config to be valid: %v", err)
	}
	invalid := Encryption{Mode: EncryptionSSES3, KMSKeyID: "alias/s3flow"}
	if err := invalid.Validate(); err == nil {
		t.Fatal("expected KMS key without SSE-KMS mode to be rejected")
	}
}

func TestMultipartPartValidation(t *testing.T) {
	part := MultipartPart{PartNumber: 1, ETag: "etag", SizeBytes: 5}
	if err := part.Validate(); err != nil {
		t.Fatalf("expected part to be valid: %v", err)
	}
	bad := MultipartPart{PartNumber: 0, ETag: "etag"}
	if err := bad.Validate(); err == nil {
		t.Fatal("expected invalid part number to be rejected")
	}
}

func TestCompletedPartsMustBeSortedAndUnique(t *testing.T) {
	parts := []MultipartPart{
		{PartNumber: 1, ETag: "etag-1"},
		{PartNumber: 2, ETag: "etag-2"},
	}
	if err := validateCompletedParts(parts); err != nil {
		t.Fatalf("expected completed parts to be valid: %v", err)
	}

	unsorted := []MultipartPart{
		{PartNumber: 2, ETag: "etag-2"},
		{PartNumber: 1, ETag: "etag-1"},
	}
	if err := validateCompletedParts(unsorted); err == nil {
		t.Fatal("expected unsorted parts to be rejected")
	}
}

func TestObjectInfoValidation(t *testing.T) {
	info := ObjectInfo{
		Object:        NewObject("my-bucket", "path/file.bin"),
		ContentLength: 1024,
		ETag:          "etag",
		LastModified:  time.Now().UTC(),
		Metadata:      map[string]string{"purpose": "test"},
	}
	if err := info.Validate(); err != nil {
		t.Fatalf("expected object info to be valid: %v", err)
	}
	info.ETag = strings.TrimSpace("")
	if err := info.Validate(); err == nil {
		t.Fatal("expected empty ETag to be rejected")
	}

	info.ETag = "etag"
	info.ChecksumType = ChecksumTypeFullObject
	if err := info.Validate(); err == nil {
		t.Fatal("expected checksum type without checksum value to be rejected")
	}

	info.Checksum = Checksum{Algorithm: ChecksumSHA256, Value: "checksum"}
	if err := info.Validate(); err != nil {
		t.Fatalf("expected full-object checksum to be valid: %v", err)
	}

	info.ChecksumType = ChecksumType("future-type")
	if err := info.Validate(); err == nil {
		t.Fatal("expected unsupported checksum type to be rejected")
	}
}
