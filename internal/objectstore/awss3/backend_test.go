package awss3

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	sdkaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

type fakeAPIClient struct {
	headObject              func(context.Context, *s3.HeadObjectInput) (*s3.HeadObjectOutput, error)
	getObject               func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error)
	putObject               func(context.Context, *s3.PutObjectInput) (*s3.PutObjectOutput, error)
	createMultipartUpload   func(context.Context, *s3.CreateMultipartUploadInput) (*s3.CreateMultipartUploadOutput, error)
	uploadPart              func(context.Context, *s3.UploadPartInput) (*s3.UploadPartOutput, error)
	listParts               func(context.Context, *s3.ListPartsInput) (*s3.ListPartsOutput, error)
	completeMultipartUpload func(context.Context, *s3.CompleteMultipartUploadInput) (*s3.CompleteMultipartUploadOutput, error)
	abortMultipartUpload    func(context.Context, *s3.AbortMultipartUploadInput) (*s3.AbortMultipartUploadOutput, error)
}

func (f *fakeAPIClient) HeadObject(
	ctx context.Context,
	input *s3.HeadObjectInput,
	_ ...func(*s3.Options),
) (*s3.HeadObjectOutput, error) {
	if f.headObject == nil {
		return nil, errors.New("unexpected HeadObject call")
	}
	return f.headObject(ctx, input)
}

func (f *fakeAPIClient) GetObject(
	ctx context.Context,
	input *s3.GetObjectInput,
	_ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	if f.getObject == nil {
		return nil, errors.New("unexpected GetObject call")
	}
	return f.getObject(ctx, input)
}

func (f *fakeAPIClient) PutObject(
	ctx context.Context,
	input *s3.PutObjectInput,
	_ ...func(*s3.Options),
) (*s3.PutObjectOutput, error) {
	if f.putObject == nil {
		return nil, errors.New("unexpected PutObject call")
	}
	return f.putObject(ctx, input)
}

func (f *fakeAPIClient) CreateMultipartUpload(
	ctx context.Context,
	input *s3.CreateMultipartUploadInput,
	_ ...func(*s3.Options),
) (*s3.CreateMultipartUploadOutput, error) {
	if f.createMultipartUpload == nil {
		return nil, errors.New("unexpected CreateMultipartUpload call")
	}
	return f.createMultipartUpload(ctx, input)
}

func (f *fakeAPIClient) UploadPart(
	ctx context.Context,
	input *s3.UploadPartInput,
	_ ...func(*s3.Options),
) (*s3.UploadPartOutput, error) {
	if f.uploadPart == nil {
		return nil, errors.New("unexpected UploadPart call")
	}
	return f.uploadPart(ctx, input)
}

func (f *fakeAPIClient) ListParts(
	ctx context.Context,
	input *s3.ListPartsInput,
	_ ...func(*s3.Options),
) (*s3.ListPartsOutput, error) {
	if f.listParts == nil {
		return nil, errors.New("unexpected ListParts call")
	}
	return f.listParts(ctx, input)
}

func (f *fakeAPIClient) CompleteMultipartUpload(
	ctx context.Context,
	input *s3.CompleteMultipartUploadInput,
	_ ...func(*s3.Options),
) (*s3.CompleteMultipartUploadOutput, error) {
	if f.completeMultipartUpload == nil {
		return nil, errors.New("unexpected CompleteMultipartUpload call")
	}
	return f.completeMultipartUpload(ctx, input)
}

func (f *fakeAPIClient) AbortMultipartUpload(
	ctx context.Context,
	input *s3.AbortMultipartUploadInput,
	_ ...func(*s3.Options),
) (*s3.AbortMultipartUploadOutput, error) {
	if f.abortMultipartUpload == nil {
		return nil, errors.New("unexpected AbortMultipartUpload call")
	}
	return f.abortMultipartUpload(ctx, input)
}

func newTestBackend(t *testing.T, client *fakeAPIClient) *Backend {
	t.Helper()
	backend, err := New(client)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	return backend
}

func TestHeadObjectTranslatesRequestAndResponse(t *testing.T) {
	lastModified := time.Date(2026, 7, 25, 10, 0, 0, 0, time.UTC)
	client := &fakeAPIClient{
		headObject: func(_ context.Context, input *s3.HeadObjectInput) (*s3.HeadObjectOutput, error) {
			if sdkaws.ToString(input.Bucket) != "my-bucket" ||
				sdkaws.ToString(input.Key) != "path/file.bin" ||
				sdkaws.ToString(input.VersionId) != "requested-version" ||
				input.ChecksumMode != types.ChecksumModeEnabled {
				t.Fatalf("unexpected HeadObject input: %+v", input)
			}
			return &s3.HeadObjectOutput{
				ContentLength:        sdkaws.Int64(1024),
				ETag:                 sdkaws.String("etag"),
				LastModified:         &lastModified,
				VersionId:            sdkaws.String("resolved-version"),
				ChecksumSHA256:       sdkaws.String("sha256"),
				ChecksumType:         types.ChecksumTypeFullObject,
				ServerSideEncryption: types.ServerSideEncryptionAwsKms,
				SSEKMSKeyId:          sdkaws.String("alias/s3flow"),
				Metadata:             map[string]string{"purpose": "test"},
			}, nil
		},
	}
	backend := newTestBackend(t, client)
	object := objectstore.NewObject("my-bucket", "path/file.bin")
	object.VersionID = "requested-version"

	got, err := backend.HeadObject(context.Background(), objectstore.HeadObjectRequest{Object: object})
	if err != nil {
		t.Fatalf("HeadObject returned error: %v", err)
	}
	if got.Object.VersionID != "resolved-version" ||
		got.Checksum.Algorithm != objectstore.ChecksumSHA256 ||
		got.ChecksumType != objectstore.ChecksumTypeFullObject {
		t.Fatalf("unexpected object info: %+v", got)
	}
	if got.Encryption.Mode != objectstore.EncryptionSSEKMS || got.Encryption.KMSKeyID != "alias/s3flow" {
		t.Fatalf("unexpected encryption: %+v", got.Encryption)
	}
}

func TestGetObjectRangeTranslatesRangeAndVersion(t *testing.T) {
	body := io.NopCloser(strings.NewReader("payload"))
	client := &fakeAPIClient{
		getObject: func(_ context.Context, input *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			if sdkaws.ToString(input.Range) != "bytes=10-19" ||
				sdkaws.ToString(input.VersionId) != "version-1" ||
				sdkaws.ToString(input.IfMatch) != "etag-1" {
				t.Fatalf("unexpected GetObject input: %+v", input)
			}
			return &s3.GetObjectOutput{
				Body:          body,
				ContentLength: sdkaws.Int64(10),
				ContentRange:  sdkaws.String("bytes 10-19/100"),
			}, nil
		},
	}
	backend := newTestBackend(t, client)
	object := objectstore.NewObject("my-bucket", "path/file.bin")
	object.VersionID = "version-1"

	got, err := backend.GetObjectRange(context.Background(), objectstore.GetObjectRangeRequest{
		Object:  object,
		Range:   objectstore.ByteRange{Start: 10, EndInclusive: 19},
		IfMatch: "etag-1",
	})
	if err != nil {
		t.Fatalf("GetObjectRange returned error: %v", err)
	}
	if got != body {
		t.Fatal("expected response body to be returned unchanged")
	}
}

func TestGetObjectRangeRejectsMismatchedResponse(t *testing.T) {
	closed := false
	body := &trackingReadCloser{
		Reader: strings.NewReader("short"),
		onClose: func() {
			closed = true
		},
	}
	client := &fakeAPIClient{
		getObject: func(context.Context, *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			return &s3.GetObjectOutput{
				Body:          body,
				ContentLength: sdkaws.Int64(5),
				ContentRange:  sdkaws.String("bytes 10-14/100"),
			}, nil
		},
	}
	backend := newTestBackend(t, client)

	_, err := backend.GetObjectRange(context.Background(), objectstore.GetObjectRangeRequest{
		Object: objectstore.NewObject("my-bucket", "path/file.bin"),
		Range:  objectstore.ByteRange{Start: 10, EndInclusive: 19},
	})
	if err == nil {
		t.Fatal("expected mismatched ranged response to be rejected")
	}
	if !closed {
		t.Fatal("expected rejected response body to be closed")
	}
}

func TestPutObjectTranslatesChecksumEncryptionAndMetadata(t *testing.T) {
	client := &fakeAPIClient{
		putObject: func(_ context.Context, input *s3.PutObjectInput) (*s3.PutObjectOutput, error) {
			if input.ChecksumAlgorithm != types.ChecksumAlgorithmSha256 ||
				sdkaws.ToString(input.ChecksumSHA256) != "checksum" {
				t.Fatalf("unexpected checksum input: %+v", input)
			}
			if input.ServerSideEncryption != types.ServerSideEncryptionAwsKms ||
				sdkaws.ToString(input.SSEKMSKeyId) != "alias/s3flow" {
				t.Fatalf("unexpected encryption input: %+v", input)
			}
			if input.Metadata["purpose"] != "test" || sdkaws.ToInt64(input.ContentLength) != 7 {
				t.Fatalf("unexpected PutObject input: %+v", input)
			}
			if sdkaws.ToString(input.IfNoneMatch) != "*" {
				t.Fatalf("expected If-None-Match precondition, got %+v", input)
			}
			return &s3.PutObjectOutput{
				ETag:           sdkaws.String("etag"),
				ChecksumSHA256: sdkaws.String("checksum"),
			}, nil
		},
	}
	backend := newTestBackend(t, client)
	result, err := backend.PutObject(context.Background(), objectstore.PutObjectRequest{
		Object:            objectstore.NewObject("my-bucket", "path/file.bin"),
		Body:              strings.NewReader("payload"),
		SizeBytes:         7,
		ChecksumAlgorithm: objectstore.ChecksumSHA256,
		Checksum:          objectstore.Checksum{Algorithm: objectstore.ChecksumSHA256, Value: "checksum"},
		IfNoneMatch:       "*",
		Encryption:        objectstore.Encryption{Mode: objectstore.EncryptionSSEKMS, KMSKeyID: "alias/s3flow"},
		Metadata:          map[string]string{"purpose": "test"},
	})
	if err != nil {
		t.Fatalf("PutObject returned error: %v", err)
	}
	if result.ETag != "etag" || result.Checksum.Value != "checksum" {
		t.Fatalf("unexpected PutObject result: %+v", result)
	}
}

func TestListPartsPaginatesAndMapsParts(t *testing.T) {
	call := 0
	client := &fakeAPIClient{
		listParts: func(_ context.Context, input *s3.ListPartsInput) (*s3.ListPartsOutput, error) {
			call++
			switch call {
			case 1:
				if input.PartNumberMarker != nil {
					t.Fatalf("expected no initial marker, got %q", sdkaws.ToString(input.PartNumberMarker))
				}
				return &s3.ListPartsOutput{
					IsTruncated:          sdkaws.Bool(true),
					NextPartNumberMarker: sdkaws.String("1"),
					Parts: []types.Part{{
						PartNumber: sdkaws.Int32(1),
						ETag:       sdkaws.String("etag-1"),
						Size:       sdkaws.Int64(5),
					}},
				}, nil
			case 2:
				if sdkaws.ToString(input.PartNumberMarker) != "1" {
					t.Fatalf("expected second-page marker 1, got %q", sdkaws.ToString(input.PartNumberMarker))
				}
				return &s3.ListPartsOutput{
					IsTruncated: sdkaws.Bool(false),
					Parts: []types.Part{{
						PartNumber: sdkaws.Int32(2),
						ETag:       sdkaws.String("etag-2"),
						Size:       sdkaws.Int64(3),
					}},
				}, nil
			default:
				t.Fatalf("unexpected ListParts call %d", call)
				return nil, nil
			}
		},
	}
	backend := newTestBackend(t, client)

	got, err := backend.ListParts(context.Background(), objectstore.ListPartsRequest{
		Object:   objectstore.NewObject("my-bucket", "path/file.bin"),
		UploadID: "upload-1",
	})
	if err != nil {
		t.Fatalf("ListParts returned error: %v", err)
	}
	if call != 2 || len(got.Parts) != 2 || got.Parts[1].PartNumber != 2 {
		t.Fatalf("unexpected ListParts result: %+v", got)
	}
}

func TestMultipartLifecycleTranslation(t *testing.T) {
	var completedInput *s3.CompleteMultipartUploadInput
	aborted := false
	client := &fakeAPIClient{
		createMultipartUpload: func(_ context.Context, input *s3.CreateMultipartUploadInput) (*s3.CreateMultipartUploadOutput, error) {
			if input.ChecksumAlgorithm != types.ChecksumAlgorithmCrc32c {
				t.Fatalf("unexpected CreateMultipartUpload input: %+v", input)
			}
			return &s3.CreateMultipartUploadOutput{UploadId: sdkaws.String("upload-1")}, nil
		},
		uploadPart: func(_ context.Context, input *s3.UploadPartInput) (*s3.UploadPartOutput, error) {
			if sdkaws.ToInt32(input.PartNumber) != 1 || sdkaws.ToString(input.UploadId) != "upload-1" {
				t.Fatalf("unexpected UploadPart input: %+v", input)
			}
			return &s3.UploadPartOutput{
				ETag:           sdkaws.String("etag-1"),
				ChecksumCRC32C: sdkaws.String("crc32c"),
			}, nil
		},
		completeMultipartUpload: func(_ context.Context, input *s3.CompleteMultipartUploadInput) (*s3.CompleteMultipartUploadOutput, error) {
			completedInput = input
			return &s3.CompleteMultipartUploadOutput{ETag: sdkaws.String("final-etag")}, nil
		},
		abortMultipartUpload: func(_ context.Context, input *s3.AbortMultipartUploadInput) (*s3.AbortMultipartUploadOutput, error) {
			aborted = sdkaws.ToString(input.UploadId) == "upload-1"
			return &s3.AbortMultipartUploadOutput{}, nil
		},
	}
	backend := newTestBackend(t, client)
	object := objectstore.NewObject("my-bucket", "path/file.bin")

	created, err := backend.CreateMultipartUpload(context.Background(), objectstore.CreateMultipartUploadRequest{
		Object:            object,
		ChecksumAlgorithm: objectstore.ChecksumCRC32C,
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload returned error: %v", err)
	}
	partResult, err := backend.UploadPart(context.Background(), objectstore.UploadPartRequest{
		Object:     object,
		UploadID:   created.UploadID,
		PartNumber: 1,
		Body:       strings.NewReader("part"),
		SizeBytes:  4,
		Checksum:   objectstore.Checksum{Algorithm: objectstore.ChecksumCRC32C, Value: "crc32c"},
	})
	if err != nil {
		t.Fatalf("UploadPart returned error: %v", err)
	}
	completed, err := backend.CompleteMultipartUpload(context.Background(), objectstore.CompleteMultipartUploadRequest{
		Object:   object,
		UploadID: created.UploadID,
		Parts:    []objectstore.MultipartPart{partResult.Part},
		IfMatch:  "destination-etag",
	})
	if err != nil {
		t.Fatalf("CompleteMultipartUpload returned error: %v", err)
	}
	if completed.ETag != "final-etag" || completedInput == nil ||
		len(completedInput.MultipartUpload.Parts) != 1 ||
		sdkaws.ToString(completedInput.IfMatch) != "destination-etag" ||
		sdkaws.ToString(completedInput.MultipartUpload.Parts[0].ChecksumCRC32C) != "crc32c" {
		t.Fatalf("unexpected completed multipart state: result=%+v input=%+v", completed, completedInput)
	}
	if err := backend.AbortMultipartUpload(context.Background(), objectstore.AbortMultipartUploadRequest{
		Object:   object,
		UploadID: created.UploadID,
	}); err != nil {
		t.Fatalf("AbortMultipartUpload returned error: %v", err)
	}
	if !aborted {
		t.Fatal("expected abort request to be translated")
	}
}

func TestAWSErrorIsClassified(t *testing.T) {
	client := &fakeAPIClient{
		headObject: func(context.Context, *s3.HeadObjectInput) (*s3.HeadObjectOutput, error) {
			return nil, &smithy.GenericAPIError{
				Code:    "SlowDown",
				Message: "retry later",
				Fault:   smithy.FaultServer,
			}
		},
	}
	backend := newTestBackend(t, client)

	_, err := backend.HeadObject(context.Background(), objectstore.HeadObjectRequest{
		Object: objectstore.NewObject("my-bucket", "path/file.bin"),
	})
	if !objectstore.ErrorHasKind(err, objectstore.ErrorThrottled) {
		t.Fatalf("expected throttled error, got %v", err)
	}
	var backendErr *objectstore.BackendError
	if !errors.As(err, &backendErr) || !backendErr.Retryable() {
		t.Fatalf("expected retryable backend error, got %v", err)
	}
}

func TestNewRejectsTypedNilClient(t *testing.T) {
	var client *fakeAPIClient
	if _, err := New(client); err == nil {
		t.Fatal("expected typed nil client to be rejected")
	}
}

func TestClientOptionsValidation(t *testing.T) {
	valid := ClientOptions{BaseEndpoint: "http://127.0.0.1:9000", UsePathStyle: true}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected options to be valid: %v", err)
	}
	invalid := []ClientOptions{
		{BaseEndpoint: "ftp://example.com"},
		{BaseEndpoint: "https://user@example.com"},
		{BaseEndpoint: "https://example.com?token=secret"},
		{Region: " us-east-1 "},
	}
	for _, options := range invalid {
		if err := options.Validate(); err == nil {
			t.Fatalf("expected options to be invalid: %+v", options)
		}
	}
}

func TestChecksumSelectionPrefersStrongestSupportedValue(t *testing.T) {
	got := checksumFromAWS(
		sdkaws.String("crc32"),
		sdkaws.String("crc32c"),
		sdkaws.String("sha1"),
		sdkaws.String("sha256"),
	)
	want := objectstore.Checksum{Algorithm: objectstore.ChecksumSHA256, Value: "sha256"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("checksum mismatch: want %+v, got %+v", want, got)
	}
}

type trackingReadCloser struct {
	io.Reader
	onClose func()
}

func (r *trackingReadCloser) Close() error {
	if r.onClose != nil {
		r.onClose()
	}
	return nil
}
