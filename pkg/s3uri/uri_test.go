package s3uri

import "testing"

func TestParseObject(t *testing.T) {
	got, err := ParseObject("s3://my-bucket/path/to/file%201.bin")
	if err != nil {
		t.Fatalf("ParseObject returned error: %v", err)
	}
	if got.Bucket != "my-bucket" {
		t.Fatalf("bucket mismatch: %q", got.Bucket)
	}
	if got.Key != "path/to/file 1.bin" {
		t.Fatalf("key mismatch: %q", got.Key)
	}
	if got.String() != "s3://my-bucket/path/to/file%201.bin" {
		t.Fatalf("canonical URI mismatch: %q", got.String())
	}
}

func TestParseObjectRejectsUnsafeInputs(t *testing.T) {
	tests := []string{
		"",
		"https://bucket/key",
		"s3://bucket-only",
		"s3://ab/key",
		"s3://Upper/key",
		"s3://192.168.0.1/key",
		"s3://bucket/key?versionId=1",
		"s3://bucket/key#fragment",
		"s3://user@bucket/key",
		"s3://bucket//double-leading-slash",
	}

	for _, test := range tests {
		if _, err := ParseObject(test); err == nil {
			t.Fatalf("expected %q to be rejected", test)
		}
	}
}

func TestValidateBucketAcceptsConservativeAWSNames(t *testing.T) {
	valid := []string{"abc", "my-bucket", "my.bucket.123", "a1-b2-c3"}
	for _, bucket := range valid {
		if err := ValidateBucket(bucket); err != nil {
			t.Fatalf("expected bucket %q to be valid: %v", bucket, err)
		}
	}
}

func TestValidateBucketRejectsInvalidNames(t *testing.T) {
	invalid := []string{"", "ab", "Upper", "bad..bucket", "bad.-bucket", "bad-.bucket", "192.168.1.1", " bucket "}
	for _, bucket := range invalid {
		if err := ValidateBucket(bucket); err == nil {
			t.Fatalf("expected bucket %q to be invalid", bucket)
		}
	}
}

func TestValidateKey(t *testing.T) {
	if err := ValidateKey("path/to/object"); err != nil {
		t.Fatalf("expected key to be valid: %v", err)
	}
	for _, key := range []string{"", "/leading", "bad\x00key"} {
		if err := ValidateKey(key); err == nil {
			t.Fatalf("expected key %q to be invalid", key)
		}
	}
}
