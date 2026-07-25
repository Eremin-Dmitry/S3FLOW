package awss3

import (
	"errors"
	"fmt"
	"strings"

	sdkaws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

type awsChecksumValues struct {
	crc32  *string
	crc32c *string
	sha1   *string
	sha256 *string
}

func checksumAlgorithmToAWS(algorithm objectstore.ChecksumAlgorithm) (types.ChecksumAlgorithm, error) {
	switch algorithm {
	case objectstore.ChecksumNone:
		return "", nil
	case objectstore.ChecksumCRC32:
		return types.ChecksumAlgorithmCrc32, nil
	case objectstore.ChecksumCRC32C:
		return types.ChecksumAlgorithmCrc32c, nil
	case objectstore.ChecksumSHA1:
		return types.ChecksumAlgorithmSha1, nil
	case objectstore.ChecksumSHA256:
		return types.ChecksumAlgorithmSha256, nil
	default:
		return "", fmt.Errorf("unsupported AWS checksum algorithm %q", algorithm)
	}
}

func checksumValuesToAWS(checksum objectstore.Checksum) awsChecksumValues {
	if checksum.Algorithm == objectstore.ChecksumNone {
		return awsChecksumValues{}
	}
	value := sdkaws.String(checksum.Value)
	switch checksum.Algorithm {
	case objectstore.ChecksumCRC32:
		return awsChecksumValues{crc32: value}
	case objectstore.ChecksumCRC32C:
		return awsChecksumValues{crc32c: value}
	case objectstore.ChecksumSHA1:
		return awsChecksumValues{sha1: value}
	case objectstore.ChecksumSHA256:
		return awsChecksumValues{sha256: value}
	default:
		return awsChecksumValues{}
	}
}

func checksumFromAWS(crc32, crc32c, sha1, sha256 *string) objectstore.Checksum {
	candidates := []struct {
		algorithm objectstore.ChecksumAlgorithm
		value     *string
	}{
		{algorithm: objectstore.ChecksumSHA256, value: sha256},
		{algorithm: objectstore.ChecksumSHA1, value: sha1},
		{algorithm: objectstore.ChecksumCRC32C, value: crc32c},
		{algorithm: objectstore.ChecksumCRC32, value: crc32},
	}
	for _, candidate := range candidates {
		if strings.TrimSpace(sdkaws.ToString(candidate.value)) != "" {
			return objectstore.Checksum{
				Algorithm: candidate.algorithm,
				Value:     sdkaws.ToString(candidate.value),
			}
		}
	}
	return objectstore.Checksum{}
}

func checksumTypeFromAWS(value types.ChecksumType) (objectstore.ChecksumType, error) {
	switch value {
	case "":
		return objectstore.ChecksumTypeUnknown, nil
	case types.ChecksumTypeFullObject:
		return objectstore.ChecksumTypeFullObject, nil
	case types.ChecksumTypeComposite:
		return objectstore.ChecksumTypeComposite, nil
	default:
		return "", fmt.Errorf("AWS S3 returned unsupported checksum type %q", value)
	}
}

func encryptionToAWS(encryption objectstore.Encryption) (types.ServerSideEncryption, *string, error) {
	if err := encryption.Validate(); err != nil {
		return "", nil, err
	}
	switch encryption.Mode {
	case objectstore.EncryptionNone:
		return "", nil, nil
	case objectstore.EncryptionSSES3:
		return types.ServerSideEncryptionAes256, nil, nil
	case objectstore.EncryptionSSEKMS:
		if encryption.KMSKeyID == "" {
			return types.ServerSideEncryptionAwsKms, nil, nil
		}
		return types.ServerSideEncryptionAwsKms, sdkaws.String(encryption.KMSKeyID), nil
	default:
		return "", nil, fmt.Errorf("unsupported AWS encryption mode %q", encryption.Mode)
	}
}

func encryptionFromAWS(mode types.ServerSideEncryption, kmsKeyID *string) (objectstore.Encryption, error) {
	switch mode {
	case "":
		return objectstore.Encryption{}, nil
	case types.ServerSideEncryptionAes256:
		return objectstore.Encryption{Mode: objectstore.EncryptionSSES3}, nil
	case types.ServerSideEncryptionAwsKms:
		return objectstore.Encryption{
			Mode:     objectstore.EncryptionSSEKMS,
			KMSKeyID: sdkaws.ToString(kmsKeyID),
		}, nil
	default:
		return objectstore.Encryption{}, fmt.Errorf("AWS S3 returned unsupported encryption mode %q", mode)
	}
}

func multipartPartFromAWS(part types.Part) (objectstore.MultipartPart, error) {
	if part.PartNumber == nil {
		return objectstore.MultipartPart{}, errors.New("AWS S3 listed a part without a part number")
	}
	if part.Size == nil {
		return objectstore.MultipartPart{}, errors.New("AWS S3 listed a part without a size")
	}
	result := objectstore.MultipartPart{
		PartNumber: int(sdkaws.ToInt32(part.PartNumber)),
		ETag:       sdkaws.ToString(part.ETag),
		Checksum: checksumFromAWS(
			part.ChecksumCRC32,
			part.ChecksumCRC32C,
			part.ChecksumSHA1,
			part.ChecksumSHA256,
		),
		SizeBytes: sdkaws.ToInt64(part.Size),
	}
	if err := result.Validate(); err != nil {
		return objectstore.MultipartPart{}, fmt.Errorf("validate AWS S3 listed part: %w", err)
	}
	return result, nil
}

func cloneMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	cloned := make(map[string]string, len(metadata))
	for key, value := range metadata {
		cloned[key] = value
	}
	return cloned
}
