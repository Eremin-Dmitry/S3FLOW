package awss3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	sdkaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

var _ objectstore.Backend = (*Backend)(nil)

func (b *Backend) HeadObject(ctx context.Context, req objectstore.HeadObjectRequest) (objectstore.ObjectInfo, error) {
	if err := b.validateRequest(ctx); err != nil {
		return objectstore.ObjectInfo{}, err
	}
	if err := req.Validate(); err != nil {
		return objectstore.ObjectInfo{}, fmt.Errorf("validate head object request: %w", err)
	}

	input := &s3.HeadObjectInput{
		Bucket:       sdkaws.String(req.Object.Bucket),
		Key:          sdkaws.String(req.Object.Key),
		ChecksumMode: types.ChecksumModeEnabled,
	}
	if req.Object.VersionID != "" {
		input.VersionId = sdkaws.String(req.Object.VersionID)
	}
	output, err := b.client.HeadObject(ctx, input)
	if err != nil {
		return objectstore.ObjectInfo{}, wrapError("head object", err)
	}
	if output == nil {
		return objectstore.ObjectInfo{}, errors.New("AWS S3 head object returned a nil output")
	}
	if output.ContentLength == nil {
		return objectstore.ObjectInfo{}, errors.New("AWS S3 head object response omitted content length")
	}
	if output.LastModified == nil {
		return objectstore.ObjectInfo{}, errors.New("AWS S3 head object response omitted last modified time")
	}

	encryption, err := encryptionFromAWS(output.ServerSideEncryption, output.SSEKMSKeyId)
	if err != nil {
		return objectstore.ObjectInfo{}, err
	}
	checksumType, err := checksumTypeFromAWS(output.ChecksumType)
	if err != nil {
		return objectstore.ObjectInfo{}, err
	}
	object := req.Object
	if output.VersionId != nil {
		object.VersionID = sdkaws.ToString(output.VersionId)
	}
	result := objectstore.ObjectInfo{
		Object:        object,
		ContentLength: sdkaws.ToInt64(output.ContentLength),
		ETag:          sdkaws.ToString(output.ETag),
		LastModified:  output.LastModified.UTC(),
		Checksum: checksumFromAWS(
			output.ChecksumCRC32,
			output.ChecksumCRC32C,
			output.ChecksumSHA1,
			output.ChecksumSHA256,
		),
		ChecksumType: checksumType,
		Encryption:   encryption,
		Metadata:     cloneMetadata(output.Metadata),
	}
	if err := result.Validate(); err != nil {
		return objectstore.ObjectInfo{}, fmt.Errorf("validate AWS S3 head object response: %w", err)
	}
	return result, nil
}

func (b *Backend) GetObjectRange(ctx context.Context, req objectstore.GetObjectRangeRequest) (io.ReadCloser, error) {
	if err := b.validateRequest(ctx); err != nil {
		return nil, err
	}
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validate get object range request: %w", err)
	}

	input := &s3.GetObjectInput{
		Bucket: sdkaws.String(req.Object.Bucket),
		Key:    sdkaws.String(req.Object.Key),
		Range:  sdkaws.String(req.Range.HeaderValue()),
	}
	if req.Object.VersionID != "" {
		input.VersionId = sdkaws.String(req.Object.VersionID)
	}
	if req.IfMatch != "" {
		input.IfMatch = sdkaws.String(req.IfMatch)
	}
	output, err := b.client.GetObject(ctx, input)
	if err != nil {
		return nil, wrapError("get object range", err)
	}
	if output == nil || output.Body == nil {
		return nil, errors.New("AWS S3 get object range returned no body")
	}
	expectedLength := req.Range.EndInclusive - req.Range.Start + 1
	if output.ContentLength == nil || sdkaws.ToInt64(output.ContentLength) != expectedLength {
		closeErr := output.Body.Close()
		return nil, errors.Join(
			fmt.Errorf(
				"AWS S3 get object range returned content length %d, expected %d",
				sdkaws.ToInt64(output.ContentLength),
				expectedLength,
			),
			closeErr,
		)
	}
	expectedContentRangePrefix := fmt.Sprintf(
		"bytes %d-%d/",
		req.Range.Start,
		req.Range.EndInclusive,
	)
	if !strings.HasPrefix(sdkaws.ToString(output.ContentRange), expectedContentRangePrefix) {
		closeErr := output.Body.Close()
		return nil, errors.Join(
			fmt.Errorf(
				"AWS S3 get object range returned content range %q, expected prefix %q",
				sdkaws.ToString(output.ContentRange),
				expectedContentRangePrefix,
			),
			closeErr,
		)
	}
	return output.Body, nil
}

func (b *Backend) PutObject(ctx context.Context, req objectstore.PutObjectRequest) (objectstore.PutObjectResult, error) {
	if err := b.validateRequest(ctx); err != nil {
		return objectstore.PutObjectResult{}, err
	}
	if err := req.Validate(); err != nil {
		return objectstore.PutObjectResult{}, fmt.Errorf("validate put object request: %w", err)
	}

	checksumAlgorithm, err := checksumAlgorithmToAWS(req.ChecksumAlgorithm)
	if err != nil {
		return objectstore.PutObjectResult{}, err
	}
	encryption, kmsKeyID, err := encryptionToAWS(req.Encryption)
	if err != nil {
		return objectstore.PutObjectResult{}, err
	}
	checksums := checksumValuesToAWS(req.Checksum)
	input := &s3.PutObjectInput{
		Bucket:               sdkaws.String(req.Object.Bucket),
		Key:                  sdkaws.String(req.Object.Key),
		Body:                 req.Body,
		ContentLength:        sdkaws.Int64(req.SizeBytes),
		ChecksumAlgorithm:    checksumAlgorithm,
		ChecksumCRC32:        checksums.crc32,
		ChecksumCRC32C:       checksums.crc32c,
		ChecksumSHA1:         checksums.sha1,
		ChecksumSHA256:       checksums.sha256,
		IfMatch:              optionalString(req.IfMatch),
		IfNoneMatch:          optionalString(req.IfNoneMatch),
		ServerSideEncryption: encryption,
		SSEKMSKeyId:          kmsKeyID,
		Metadata:             cloneMetadata(req.Metadata),
	}
	if req.ContentType != "" {
		input.ContentType = sdkaws.String(req.ContentType)
	}
	if req.ContentDisposition != "" {
		input.ContentDisposition = sdkaws.String(req.ContentDisposition)
	}

	output, err := b.client.PutObject(ctx, input)
	if err != nil {
		return objectstore.PutObjectResult{}, wrapError("put object", err)
	}
	if output == nil {
		return objectstore.PutObjectResult{}, errors.New("AWS S3 put object returned a nil output")
	}
	result := objectstore.PutObjectResult{
		ETag: sdkaws.ToString(output.ETag),
		Checksum: checksumFromAWS(
			output.ChecksumCRC32,
			output.ChecksumCRC32C,
			output.ChecksumSHA1,
			output.ChecksumSHA256,
		),
	}
	if err := result.Validate(); err != nil {
		return objectstore.PutObjectResult{}, fmt.Errorf("validate AWS S3 put object response: %w", err)
	}
	return result, nil
}

func (b *Backend) CreateMultipartUpload(
	ctx context.Context,
	req objectstore.CreateMultipartUploadRequest,
) (objectstore.CreateMultipartUploadResult, error) {
	if err := b.validateRequest(ctx); err != nil {
		return objectstore.CreateMultipartUploadResult{}, err
	}
	if err := req.Validate(); err != nil {
		return objectstore.CreateMultipartUploadResult{}, fmt.Errorf("validate create multipart upload request: %w", err)
	}

	checksumAlgorithm, err := checksumAlgorithmToAWS(req.ChecksumAlgorithm)
	if err != nil {
		return objectstore.CreateMultipartUploadResult{}, err
	}
	encryption, kmsKeyID, err := encryptionToAWS(req.Encryption)
	if err != nil {
		return objectstore.CreateMultipartUploadResult{}, err
	}
	input := &s3.CreateMultipartUploadInput{
		Bucket:               sdkaws.String(req.Object.Bucket),
		Key:                  sdkaws.String(req.Object.Key),
		ChecksumAlgorithm:    checksumAlgorithm,
		ServerSideEncryption: encryption,
		SSEKMSKeyId:          kmsKeyID,
		Metadata:             cloneMetadata(req.Metadata),
	}
	if req.ContentType != "" {
		input.ContentType = sdkaws.String(req.ContentType)
	}
	if req.ContentDisposition != "" {
		input.ContentDisposition = sdkaws.String(req.ContentDisposition)
	}

	output, err := b.client.CreateMultipartUpload(ctx, input)
	if err != nil {
		return objectstore.CreateMultipartUploadResult{}, wrapError("create multipart upload", err)
	}
	if output == nil {
		return objectstore.CreateMultipartUploadResult{}, errors.New("AWS S3 create multipart upload returned a nil output")
	}
	result := objectstore.CreateMultipartUploadResult{UploadID: sdkaws.ToString(output.UploadId)}
	if err := result.Validate(); err != nil {
		return objectstore.CreateMultipartUploadResult{}, fmt.Errorf("validate AWS S3 create multipart upload response: %w", err)
	}
	return result, nil
}

func (b *Backend) UploadPart(
	ctx context.Context,
	req objectstore.UploadPartRequest,
) (objectstore.UploadPartResult, error) {
	if err := b.validateRequest(ctx); err != nil {
		return objectstore.UploadPartResult{}, err
	}
	if err := req.Validate(); err != nil {
		return objectstore.UploadPartResult{}, fmt.Errorf("validate upload part request: %w", err)
	}

	checksumAlgorithm, err := checksumAlgorithmToAWS(req.Checksum.Algorithm)
	if err != nil {
		return objectstore.UploadPartResult{}, err
	}
	checksums := checksumValuesToAWS(req.Checksum)
	input := &s3.UploadPartInput{
		Bucket:            sdkaws.String(req.Object.Bucket),
		Key:               sdkaws.String(req.Object.Key),
		UploadId:          sdkaws.String(req.UploadID),
		PartNumber:        sdkaws.Int32(int32(req.PartNumber)),
		Body:              req.Body,
		ContentLength:     sdkaws.Int64(req.SizeBytes),
		ChecksumAlgorithm: checksumAlgorithm,
		ChecksumCRC32:     checksums.crc32,
		ChecksumCRC32C:    checksums.crc32c,
		ChecksumSHA1:      checksums.sha1,
		ChecksumSHA256:    checksums.sha256,
	}
	output, err := b.client.UploadPart(ctx, input)
	if err != nil {
		return objectstore.UploadPartResult{}, wrapError("upload part", err)
	}
	if output == nil {
		return objectstore.UploadPartResult{}, errors.New("AWS S3 upload part returned a nil output")
	}
	result := objectstore.UploadPartResult{
		Part: objectstore.MultipartPart{
			PartNumber: req.PartNumber,
			ETag:       sdkaws.ToString(output.ETag),
			Checksum: checksumFromAWS(
				output.ChecksumCRC32,
				output.ChecksumCRC32C,
				output.ChecksumSHA1,
				output.ChecksumSHA256,
			),
			SizeBytes: req.SizeBytes,
		},
	}
	if err := result.Validate(); err != nil {
		return objectstore.UploadPartResult{}, fmt.Errorf("validate AWS S3 upload part response: %w", err)
	}
	return result, nil
}

func (b *Backend) ListParts(
	ctx context.Context,
	req objectstore.ListPartsRequest,
) (objectstore.ListPartsResult, error) {
	if err := b.validateRequest(ctx); err != nil {
		return objectstore.ListPartsResult{}, err
	}
	if err := req.Validate(); err != nil {
		return objectstore.ListPartsResult{}, fmt.Errorf("validate list parts request: %w", err)
	}

	result := objectstore.ListPartsResult{}
	seenMarkers := make(map[string]struct{})
	var marker *string
	for {
		output, err := b.client.ListParts(ctx, &s3.ListPartsInput{
			Bucket:           sdkaws.String(req.Object.Bucket),
			Key:              sdkaws.String(req.Object.Key),
			UploadId:         sdkaws.String(req.UploadID),
			PartNumberMarker: marker,
		})
		if err != nil {
			return objectstore.ListPartsResult{}, wrapError("list parts", err)
		}
		if output == nil {
			return objectstore.ListPartsResult{}, errors.New("AWS S3 list parts returned a nil output")
		}
		for _, awsPart := range output.Parts {
			part, err := multipartPartFromAWS(awsPart)
			if err != nil {
				return objectstore.ListPartsResult{}, err
			}
			result.Parts = append(result.Parts, part)
		}
		if !sdkaws.ToBool(output.IsTruncated) {
			break
		}
		nextMarker := strings.TrimSpace(sdkaws.ToString(output.NextPartNumberMarker))
		if nextMarker == "" {
			return objectstore.ListPartsResult{}, errors.New("AWS S3 list parts response is truncated without a next marker")
		}
		if _, exists := seenMarkers[nextMarker]; exists {
			return objectstore.ListPartsResult{}, errors.New("AWS S3 list parts returned a repeated pagination marker")
		}
		seenMarkers[nextMarker] = struct{}{}
		marker = sdkaws.String(nextMarker)
	}
	if err := result.Validate(); err != nil {
		return objectstore.ListPartsResult{}, fmt.Errorf("validate AWS S3 list parts response: %w", err)
	}
	return result, nil
}

func (b *Backend) CompleteMultipartUpload(
	ctx context.Context,
	req objectstore.CompleteMultipartUploadRequest,
) (objectstore.CompleteMultipartUploadResult, error) {
	if err := b.validateRequest(ctx); err != nil {
		return objectstore.CompleteMultipartUploadResult{}, err
	}
	if err := req.Validate(); err != nil {
		return objectstore.CompleteMultipartUploadResult{}, fmt.Errorf("validate complete multipart upload request: %w", err)
	}

	completedParts := make([]types.CompletedPart, 0, len(req.Parts))
	for _, part := range req.Parts {
		checksums := checksumValuesToAWS(part.Checksum)
		completedParts = append(completedParts, types.CompletedPart{
			PartNumber:     sdkaws.Int32(int32(part.PartNumber)),
			ETag:           sdkaws.String(part.ETag),
			ChecksumCRC32:  checksums.crc32,
			ChecksumCRC32C: checksums.crc32c,
			ChecksumSHA1:   checksums.sha1,
			ChecksumSHA256: checksums.sha256,
		})
	}
	output, err := b.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:      sdkaws.String(req.Object.Bucket),
		Key:         sdkaws.String(req.Object.Key),
		UploadId:    sdkaws.String(req.UploadID),
		IfMatch:     optionalString(req.IfMatch),
		IfNoneMatch: optionalString(req.IfNoneMatch),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completedParts,
		},
	})
	if err != nil {
		return objectstore.CompleteMultipartUploadResult{}, wrapError("complete multipart upload", err)
	}
	if output == nil {
		return objectstore.CompleteMultipartUploadResult{}, errors.New("AWS S3 complete multipart upload returned a nil output")
	}
	result := objectstore.CompleteMultipartUploadResult{
		ETag: sdkaws.ToString(output.ETag),
		Checksum: checksumFromAWS(
			output.ChecksumCRC32,
			output.ChecksumCRC32C,
			output.ChecksumSHA1,
			output.ChecksumSHA256,
		),
	}
	if err := result.Validate(); err != nil {
		return objectstore.CompleteMultipartUploadResult{}, fmt.Errorf("validate AWS S3 complete multipart upload response: %w", err)
	}
	return result, nil
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return sdkaws.String(value)
}

func (b *Backend) AbortMultipartUpload(ctx context.Context, req objectstore.AbortMultipartUploadRequest) error {
	if err := b.validateRequest(ctx); err != nil {
		return err
	}
	if err := req.Validate(); err != nil {
		return fmt.Errorf("validate abort multipart upload request: %w", err)
	}

	_, err := b.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   sdkaws.String(req.Object.Bucket),
		Key:      sdkaws.String(req.Object.Key),
		UploadId: sdkaws.String(req.UploadID),
	})
	if err != nil {
		return wrapError("abort multipart upload", err)
	}
	return nil
}

func (b *Backend) validateRequest(ctx context.Context) error {
	if b == nil || b.client == nil {
		return errors.New("AWS S3 backend is not initialized")
	}
	if ctx == nil {
		return errors.New("AWS S3 request context is nil")
	}
	return ctx.Err()
}
