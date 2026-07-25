package objectstore

import (
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/Eremin-Dmitry/s3flow/pkg/s3uri"
)

const (
	MinPartNumber = 1
	MaxPartNumber = 10000
)

// Object identifies an S3 object. VersionID is optional and is mostly used for safe resumed downloads.
type Object struct {
	Bucket    string
	Key       string
	VersionID string
}

func NewObject(bucket string, key string) Object {
	return Object{Bucket: strings.TrimSpace(bucket), Key: strings.TrimSpace(key)}
}

func (o Object) Validate() error {
	if err := (s3uri.URI{Bucket: o.Bucket, Key: o.Key}).ValidateObject(); err != nil {
		return err
	}
	if strings.TrimSpace(o.VersionID) != o.VersionID {
		return errors.New("version id cannot contain surrounding whitespace")
	}
	return nil
}

func (o Object) URI() string {
	return (s3uri.URI{Bucket: o.Bucket, Key: o.Key}).String()
}

// ChecksumAlgorithm is intentionally small for the first backend contract.
// Additional algorithms can be added when checksum verification is wired into transfer execution.
type ChecksumAlgorithm string

const (
	ChecksumNone   ChecksumAlgorithm = ""
	ChecksumCRC32  ChecksumAlgorithm = "CRC32"
	ChecksumCRC32C ChecksumAlgorithm = "CRC32C"
	ChecksumSHA1   ChecksumAlgorithm = "SHA1"
	ChecksumSHA256 ChecksumAlgorithm = "SHA256"
)

func (a ChecksumAlgorithm) Validate() error {
	switch a {
	case ChecksumNone, ChecksumCRC32, ChecksumCRC32C, ChecksumSHA1, ChecksumSHA256:
		return nil
	default:
		return fmt.Errorf("unsupported checksum algorithm %q", a)
	}
}

// Checksum stores service-returned checksum values. The values are provider encoded strings.
type Checksum struct {
	Algorithm ChecksumAlgorithm
	Value     string
}

func (c Checksum) Validate() error {
	if err := c.Algorithm.Validate(); err != nil {
		return err
	}
	if c.Algorithm == ChecksumNone && c.Value != "" {
		return errors.New("checksum value requires an algorithm")
	}
	if c.Algorithm != ChecksumNone && strings.TrimSpace(c.Value) == "" {
		return errors.New("checksum value cannot be empty when algorithm is set")
	}
	return nil
}

type ChecksumType string

const (
	ChecksumTypeUnknown    ChecksumType = ""
	ChecksumTypeFullObject ChecksumType = "FULL_OBJECT"
	ChecksumTypeComposite  ChecksumType = "COMPOSITE"
)

func (t ChecksumType) Validate() error {
	switch t {
	case ChecksumTypeUnknown, ChecksumTypeFullObject, ChecksumTypeComposite:
		return nil
	default:
		return fmt.Errorf("unsupported checksum type %q", t)
	}
}

// EncryptionMode covers server-side encryption modes used by AWS S3.
type EncryptionMode string

const (
	EncryptionNone   EncryptionMode = ""
	EncryptionSSES3  EncryptionMode = "AES256"
	EncryptionSSEKMS EncryptionMode = "aws:kms"
)

func (m EncryptionMode) Validate() error {
	switch m {
	case EncryptionNone, EncryptionSSES3, EncryptionSSEKMS:
		return nil
	default:
		return fmt.Errorf("unsupported encryption mode %q", m)
	}
}

type Encryption struct {
	Mode     EncryptionMode
	KMSKeyID string
}

func (e Encryption) Validate() error {
	if err := e.Mode.Validate(); err != nil {
		return err
	}
	if e.Mode != EncryptionSSEKMS && strings.TrimSpace(e.KMSKeyID) != "" {
		return errors.New("kms key id can only be set for SSE-KMS")
	}
	if strings.TrimSpace(e.KMSKeyID) != e.KMSKeyID {
		return errors.New("kms key id cannot contain surrounding whitespace")
	}
	return nil
}

// ByteRange is an inclusive byte range for ranged downloads.
type ByteRange struct {
	Start        int64
	EndInclusive int64
}

func (r ByteRange) Validate() error {
	if r.Start < 0 {
		return errors.New("range start cannot be negative")
	}
	if r.EndInclusive < r.Start {
		return errors.New("range end cannot be before start")
	}
	return nil
}

func (r ByteRange) HeaderValue() string {
	return fmt.Sprintf("bytes=%d-%d", r.Start, r.EndInclusive)
}

// MultipartPart is a durable representation of one completed multipart part.
type MultipartPart struct {
	PartNumber int
	ETag       string
	Checksum   Checksum
	SizeBytes  int64
}

func (p MultipartPart) Validate() error {
	if p.PartNumber < MinPartNumber || p.PartNumber > MaxPartNumber {
		return fmt.Errorf("part number must be between %d and %d", MinPartNumber, MaxPartNumber)
	}
	if strings.TrimSpace(p.ETag) == "" {
		return errors.New("part ETag cannot be empty")
	}
	if p.SizeBytes < 0 {
		return errors.New("part size cannot be negative")
	}
	if err := p.Checksum.Validate(); err != nil {
		return fmt.Errorf("part checksum: %w", err)
	}
	return nil
}

func validateCompletedParts(parts []MultipartPart) error {
	if len(parts) == 0 {
		return errors.New("completed parts cannot be empty")
	}
	lastPartNumber := 0
	for _, part := range parts {
		if err := part.Validate(); err != nil {
			return err
		}
		if part.PartNumber <= lastPartNumber {
			return errors.New("completed parts must be sorted by unique ascending part number")
		}
		lastPartNumber = part.PartNumber
	}
	return nil
}

func normalizeMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	result := make(map[string]string, len(metadata))
	for key, value := range metadata {
		trimmedKey := strings.TrimSpace(key)
		if trimmedKey == "" {
			continue
		}
		result[trimmedKey] = strings.TrimSpace(value)
	}
	return result
}

func sortedMetadataKeys(metadata map[string]string) []string {
	keys := make([]string, 0, len(metadata))
	for key := range metadata {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Compile-time guard that request bodies can use any io.Reader without requiring seekability.
var _ io.Reader

// ObjectInfo describes object identity and metadata returned by HeadObject.
type ObjectInfo struct {
	Object        Object
	ContentLength int64
	ETag          string
	LastModified  time.Time
	Checksum      Checksum
	ChecksumType  ChecksumType
	Encryption    Encryption
	Metadata      map[string]string
}

func (i ObjectInfo) Validate() error {
	if err := i.Object.Validate(); err != nil {
		return err
	}
	if i.ContentLength < 0 {
		return errors.New("content length cannot be negative")
	}
	if strings.TrimSpace(i.ETag) == "" {
		return errors.New("ETag cannot be empty")
	}
	if i.LastModified.IsZero() {
		return errors.New("last modified time cannot be zero")
	}
	if err := i.Checksum.Validate(); err != nil {
		return fmt.Errorf("checksum: %w", err)
	}
	if err := i.ChecksumType.Validate(); err != nil {
		return fmt.Errorf("checksum type: %w", err)
	}
	if i.Checksum.Algorithm == ChecksumNone && i.ChecksumType != ChecksumTypeUnknown {
		return errors.New("checksum type requires a checksum value")
	}
	if err := i.Encryption.Validate(); err != nil {
		return fmt.Errorf("encryption: %w", err)
	}
	return nil
}
