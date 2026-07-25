package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Backend is the storage contract used by upload and download transfer engines.
// Implementations must translate these project-owned types to provider SDK calls.
type Backend interface {
	HeadObject(ctx context.Context, req HeadObjectRequest) (ObjectInfo, error)
	GetObjectRange(ctx context.Context, req GetObjectRangeRequest) (io.ReadCloser, error)
	PutObject(ctx context.Context, req PutObjectRequest) (PutObjectResult, error)

	CreateMultipartUpload(ctx context.Context, req CreateMultipartUploadRequest) (CreateMultipartUploadResult, error)
	UploadPart(ctx context.Context, req UploadPartRequest) (UploadPartResult, error)
	ListParts(ctx context.Context, req ListPartsRequest) (ListPartsResult, error)
	CompleteMultipartUpload(ctx context.Context, req CompleteMultipartUploadRequest) (CompleteMultipartUploadResult, error)
	AbortMultipartUpload(ctx context.Context, req AbortMultipartUploadRequest) error
}

type HeadObjectRequest struct {
	Object Object
}

func (r HeadObjectRequest) Validate() error {
	return r.Object.Validate()
}

type GetObjectRangeRequest struct {
	Object  Object
	Range   ByteRange
	IfMatch string
}

func (r GetObjectRangeRequest) Validate() error {
	if err := r.Object.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(r.IfMatch) != r.IfMatch {
		return errors.New("If-Match ETag cannot contain surrounding whitespace")
	}
	return r.Range.Validate()
}

type PutObjectRequest struct {
	Object             Object
	Body               io.Reader
	SizeBytes          int64
	ChecksumAlgorithm  ChecksumAlgorithm
	Checksum           Checksum
	IfMatch            string
	IfNoneMatch        string
	Encryption         Encryption
	Metadata           map[string]string
	ContentType        string
	ContentDisposition string
}

func (r PutObjectRequest) Validate() error {
	if err := validateWritableObject(r.Object); err != nil {
		return err
	}
	if r.Body == nil {
		return errors.New("put object body cannot be nil")
	}
	if r.SizeBytes < 0 {
		return errors.New("put object size cannot be negative")
	}
	if err := r.ChecksumAlgorithm.Validate(); err != nil {
		return err
	}
	if err := r.Checksum.Validate(); err != nil {
		return err
	}
	if r.ChecksumAlgorithm != ChecksumNone &&
		r.Checksum.Algorithm != ChecksumNone &&
		r.ChecksumAlgorithm != r.Checksum.Algorithm {
		return errors.New("put object checksum value must match the requested checksum algorithm")
	}
	if err := validateWritePreconditions(r.IfMatch, r.IfNoneMatch); err != nil {
		return err
	}
	if err := r.Encryption.Validate(); err != nil {
		return err
	}
	for _, key := range sortedMetadataKeys(r.Metadata) {
		if strings.TrimSpace(key) == "" {
			return errors.New("metadata key cannot be empty")
		}
	}
	return nil
}

type PutObjectResult struct {
	ETag     string
	Checksum Checksum
}

func (r PutObjectResult) Validate() error {
	if strings.TrimSpace(r.ETag) == "" {
		return errors.New("ETag cannot be empty")
	}
	return r.Checksum.Validate()
}

type CreateMultipartUploadRequest struct {
	Object             Object
	ChecksumAlgorithm  ChecksumAlgorithm
	Encryption         Encryption
	Metadata           map[string]string
	ContentType        string
	ContentDisposition string
}

func (r CreateMultipartUploadRequest) Validate() error {
	if err := validateWritableObject(r.Object); err != nil {
		return err
	}
	if err := r.ChecksumAlgorithm.Validate(); err != nil {
		return err
	}
	if err := r.Encryption.Validate(); err != nil {
		return err
	}
	for _, key := range sortedMetadataKeys(r.Metadata) {
		if strings.TrimSpace(key) == "" {
			return errors.New("metadata key cannot be empty")
		}
	}
	return nil
}

type CreateMultipartUploadResult struct {
	UploadID string
}

func (r CreateMultipartUploadResult) Validate() error {
	if strings.TrimSpace(r.UploadID) == "" {
		return errors.New("upload id cannot be empty")
	}
	return nil
}

type UploadPartRequest struct {
	Object     Object
	UploadID   string
	PartNumber int
	Body       io.Reader
	SizeBytes  int64
	Checksum   Checksum
}

func (r UploadPartRequest) Validate() error {
	if err := validateWritableObject(r.Object); err != nil {
		return err
	}
	if strings.TrimSpace(r.UploadID) == "" {
		return errors.New("upload id cannot be empty")
	}
	if r.PartNumber < MinPartNumber || r.PartNumber > MaxPartNumber {
		return fmt.Errorf("part number must be between %d and %d", MinPartNumber, MaxPartNumber)
	}
	if r.Body == nil {
		return errors.New("upload part body cannot be nil")
	}
	if r.SizeBytes <= 0 {
		return errors.New("upload part size must be positive")
	}
	if err := r.Checksum.Validate(); err != nil {
		return err
	}
	return nil
}

type UploadPartResult struct {
	Part MultipartPart
}

func (r UploadPartResult) Validate() error {
	return r.Part.Validate()
}

type ListPartsRequest struct {
	Object   Object
	UploadID string
}

func (r ListPartsRequest) Validate() error {
	if err := validateWritableObject(r.Object); err != nil {
		return err
	}
	if strings.TrimSpace(r.UploadID) == "" {
		return errors.New("upload id cannot be empty")
	}
	return nil
}

type ListPartsResult struct {
	Parts []MultipartPart
}

func (r ListPartsResult) Validate() error {
	if len(r.Parts) == 0 {
		return nil
	}
	return validateCompletedParts(r.Parts)
}

type CompleteMultipartUploadRequest struct {
	Object      Object
	UploadID    string
	Parts       []MultipartPart
	IfMatch     string
	IfNoneMatch string
}

func (r CompleteMultipartUploadRequest) Validate() error {
	if err := validateWritableObject(r.Object); err != nil {
		return err
	}
	if strings.TrimSpace(r.UploadID) == "" {
		return errors.New("upload id cannot be empty")
	}
	if err := validateWritePreconditions(r.IfMatch, r.IfNoneMatch); err != nil {
		return err
	}
	return validateCompletedParts(r.Parts)
}

type CompleteMultipartUploadResult struct {
	ETag     string
	Checksum Checksum
}

func (r CompleteMultipartUploadResult) Validate() error {
	if strings.TrimSpace(r.ETag) == "" {
		return errors.New("ETag cannot be empty")
	}
	return r.Checksum.Validate()
}

type AbortMultipartUploadRequest struct {
	Object   Object
	UploadID string
}

func (r AbortMultipartUploadRequest) Validate() error {
	if err := validateWritableObject(r.Object); err != nil {
		return err
	}
	if strings.TrimSpace(r.UploadID) == "" {
		return errors.New("upload id cannot be empty")
	}
	return nil
}

func validateWritableObject(object Object) error {
	if err := object.Validate(); err != nil {
		return err
	}
	if object.VersionID != "" {
		return errors.New("write and multipart requests cannot target an object version")
	}
	return nil
}

func validateWritePreconditions(ifMatch string, ifNoneMatch string) error {
	if strings.TrimSpace(ifMatch) != ifMatch {
		return errors.New("If-Match ETag cannot contain surrounding whitespace")
	}
	if strings.TrimSpace(ifNoneMatch) != ifNoneMatch {
		return errors.New("If-None-Match value cannot contain surrounding whitespace")
	}
	if ifMatch != "" && ifNoneMatch != "" {
		return errors.New("write request cannot contain both If-Match and If-None-Match")
	}
	return nil
}
