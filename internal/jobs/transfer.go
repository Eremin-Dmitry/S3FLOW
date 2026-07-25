package jobs

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

const MaxTransferParts = 10000

// EndpointIdentity is a durable snapshot of a local path or S3 object at plan
// creation time. It prevents resume from silently switching to different data.
type EndpointIdentity struct {
	Location   Location
	Exists     bool
	SizeBytes  int64
	ModifiedAt time.Time
	ETag       string
	VersionID  string
}

func MissingEndpoint(location Location) EndpointIdentity {
	return EndpointIdentity{Location: location}
}

func LocalFileIdentity(location Location, sizeBytes int64, modifiedAt time.Time) EndpointIdentity {
	return EndpointIdentity{
		Location:   location,
		Exists:     true,
		SizeBytes:  sizeBytes,
		ModifiedAt: modifiedAt.UTC(),
	}
}

func S3ObjectIdentity(
	location Location,
	sizeBytes int64,
	modifiedAt time.Time,
	etag string,
	versionID string,
) EndpointIdentity {
	return EndpointIdentity{
		Location:   location,
		Exists:     true,
		SizeBytes:  sizeBytes,
		ModifiedAt: modifiedAt.UTC(),
		ETag:       strings.TrimSpace(etag),
		VersionID:  strings.TrimSpace(versionID),
	}
}

func (i EndpointIdentity) Validate() error {
	if err := i.Location.Validate(); err != nil {
		return fmt.Errorf("identity location: %w", err)
	}
	if i.SizeBytes < 0 {
		return errors.New("identity size cannot be negative")
	}
	if strings.TrimSpace(i.ETag) != i.ETag {
		return errors.New("identity ETag cannot contain surrounding whitespace")
	}
	if strings.TrimSpace(i.VersionID) != i.VersionID {
		return errors.New("identity version ID cannot contain surrounding whitespace")
	}
	if !i.Exists {
		if i.SizeBytes != 0 || !i.ModifiedAt.IsZero() || i.ETag != "" || i.VersionID != "" {
			return errors.New("missing endpoint identity cannot contain object metadata")
		}
		return nil
	}
	if i.ModifiedAt.IsZero() {
		return errors.New("existing endpoint identity requires modification time")
	}

	switch i.Location.Kind {
	case LocationLocalPath:
		if i.ETag != "" || i.VersionID != "" {
			return errors.New("local endpoint identity cannot contain ETag or version ID")
		}
	case LocationS3Object:
		if i.ETag == "" {
			return errors.New("S3 endpoint identity requires an ETag")
		}
	default:
		return fmt.Errorf("unsupported identity location kind %q", i.Location.Kind)
	}
	return nil
}

// TransferPlan freezes the identities and byte layout used by transfer
// execution and recovery.
type TransferPlan struct {
	JobID              ID
	Revision           int64
	Direction          Direction
	Source             EndpointIdentity
	Destination        EndpointIdentity
	TotalBytes         int64
	PartSizeBytes      int64
	PartCount          int
	MultipartUploadID  string
	TemporaryLocalPath string
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

func (p TransferPlan) Validate() error {
	if strings.TrimSpace(string(p.JobID)) == "" {
		return errors.New("transfer plan job id cannot be empty")
	}
	if p.Revision < 0 {
		return errors.New("transfer plan revision cannot be negative")
	}
	if err := p.Direction.Validate(); err != nil {
		return err
	}
	if err := p.Source.Validate(); err != nil {
		return fmt.Errorf("source identity: %w", err)
	}
	if !p.Source.Exists {
		return errors.New("transfer plan source must exist")
	}
	if err := p.Destination.Validate(); err != nil {
		return fmt.Errorf("destination identity: %w", err)
	}
	if err := validateDirectionLocations(p.Direction, p.Source.Location, p.Destination.Location); err != nil {
		return err
	}
	if p.TotalBytes < 0 || p.TotalBytes != p.Source.SizeBytes {
		return errors.New("transfer plan total bytes must equal source identity size")
	}
	if p.PartSizeBytes <= 0 {
		return errors.New("transfer plan part size must be positive")
	}
	expectedPartCount := partCount(p.TotalBytes, p.PartSizeBytes)
	if p.PartCount != expectedPartCount {
		return fmt.Errorf("transfer plan part count must be %d, got %d", expectedPartCount, p.PartCount)
	}
	if p.PartCount > MaxTransferParts {
		return fmt.Errorf("transfer plan cannot exceed %d parts", MaxTransferParts)
	}
	if strings.TrimSpace(p.MultipartUploadID) != p.MultipartUploadID {
		return errors.New("multipart upload id cannot contain surrounding whitespace")
	}
	if strings.TrimSpace(p.TemporaryLocalPath) != p.TemporaryLocalPath {
		return errors.New("temporary local path cannot contain surrounding whitespace")
	}
	switch p.Direction {
	case DirectionUpload:
		if p.TemporaryLocalPath != "" {
			return errors.New("upload plan cannot contain a temporary local path")
		}
	case DirectionDownload:
		if p.MultipartUploadID != "" {
			return errors.New("download plan cannot contain a multipart upload id")
		}
		if p.TemporaryLocalPath == "" {
			return errors.New("download plan requires a temporary local path")
		}
		if filepath.Clean(p.TemporaryLocalPath) == filepath.Clean(p.Destination.Location.Path) {
			return errors.New("download temporary path must differ from destination path")
		}
		if filepath.Dir(filepath.Clean(p.TemporaryLocalPath)) !=
			filepath.Dir(filepath.Clean(p.Destination.Location.Path)) {
			return errors.New("download temporary path must share the destination directory")
		}
	}
	if p.CreatedAt.IsZero() || p.UpdatedAt.IsZero() {
		return errors.New("transfer plan timestamps cannot be zero")
	}
	if p.UpdatedAt.Before(p.CreatedAt) {
		return errors.New("transfer plan updated time cannot precede creation time")
	}
	return nil
}

type PartStatus string

const (
	PartPending   PartStatus = "pending"
	PartRunning   PartStatus = "running"
	PartCompleted PartStatus = "completed"
	PartFailed    PartStatus = "failed"
)

func (s PartStatus) Validate() error {
	switch s {
	case PartPending, PartRunning, PartCompleted, PartFailed:
		return nil
	default:
		return fmt.Errorf("unsupported transfer part status %q", s)
	}
}

func CanTransitionPart(from PartStatus, to PartStatus) bool {
	if from == to {
		return true
	}
	switch from {
	case PartPending:
		return to == PartRunning
	case PartRunning:
		return to == PartCompleted || to == PartFailed
	case PartFailed:
		return to == PartRunning
	case PartCompleted:
		return false
	default:
		return false
	}
}

// TransferPart is the durable execution state of one byte range.
type TransferPart struct {
	JobID             ID
	Number            int
	Revision          int64
	OffsetBytes       int64
	SizeBytes         int64
	Status            PartStatus
	ETag              string
	ChecksumAlgorithm string
	ChecksumValue     string
	Attempts          int
	LastError         string
	UpdatedAt         time.Time
}

func (p TransferPart) Validate() error {
	if strings.TrimSpace(string(p.JobID)) == "" {
		return errors.New("transfer part job id cannot be empty")
	}
	if p.Number < 1 || p.Number > MaxTransferParts {
		return fmt.Errorf("transfer part number must be between 1 and %d", MaxTransferParts)
	}
	if p.Revision < 0 {
		return errors.New("transfer part revision cannot be negative")
	}
	if p.OffsetBytes < 0 || p.SizeBytes < 0 {
		return errors.New("transfer part offset and size cannot be negative")
	}
	if err := p.Status.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(p.ETag) != p.ETag {
		return errors.New("transfer part ETag cannot contain surrounding whitespace")
	}
	if strings.TrimSpace(p.ChecksumAlgorithm) != p.ChecksumAlgorithm ||
		strings.TrimSpace(p.ChecksumValue) != p.ChecksumValue {
		return errors.New("transfer part checksum cannot contain surrounding whitespace")
	}
	if (p.ChecksumAlgorithm == "") != (p.ChecksumValue == "") {
		return errors.New("transfer part checksum algorithm and value must be set together")
	}
	if p.Attempts < 0 {
		return errors.New("transfer part attempts cannot be negative")
	}
	if strings.TrimSpace(p.LastError) != p.LastError {
		return errors.New("transfer part error cannot contain surrounding whitespace")
	}
	switch p.Status {
	case PartPending:
		if p.Attempts != 0 || p.LastError != "" || p.ETag != "" || p.ChecksumValue != "" {
			return errors.New("pending transfer part cannot contain execution results")
		}
	case PartRunning:
		if p.Attempts == 0 || p.LastError != "" {
			return errors.New("running transfer part requires an attempt and no error")
		}
		if p.ETag != "" || p.ChecksumValue != "" {
			return errors.New("running transfer part cannot contain completed results")
		}
	case PartCompleted:
		if p.Attempts == 0 || p.LastError != "" {
			return errors.New("completed transfer part requires an attempt and no error")
		}
	case PartFailed:
		if p.Attempts == 0 || p.LastError == "" {
			return errors.New("failed transfer part requires an attempt and error")
		}
		if p.ETag != "" || p.ChecksumValue != "" {
			return errors.New("failed transfer part cannot contain completed results")
		}
	}
	if p.UpdatedAt.IsZero() {
		return errors.New("transfer part updated time cannot be zero")
	}
	return nil
}

// NewTransferPlan validates endpoint identities and creates the complete,
// deterministic byte layout for a job.
func NewTransferPlan(
	job Job,
	source EndpointIdentity,
	destination EndpointIdentity,
	temporaryLocalPath string,
	now time.Time,
) (TransferPlan, []TransferPart, error) {
	if err := job.Validate(); err != nil {
		return TransferPlan{}, nil, fmt.Errorf("validate job for transfer plan: %w", err)
	}
	if job.Status.IsTerminal() {
		return TransferPlan{}, nil, errors.New("cannot plan a terminal job")
	}
	if source.Location != job.Source || destination.Location != job.Destination {
		return TransferPlan{}, nil, errors.New("transfer plan identities must match job locations")
	}
	if now.IsZero() {
		return TransferPlan{}, nil, errors.New("transfer plan time cannot be zero")
	}

	partSizeBytes := job.Policy.PartSizeBytes
	count := partCount(source.SizeBytes, partSizeBytes)
	if count > MaxTransferParts {
		partSizeBytes = ceilDiv(source.SizeBytes, MaxTransferParts)
		count = partCount(source.SizeBytes, partSizeBytes)
	}
	plan := TransferPlan{
		JobID:              job.ID,
		Direction:          job.Direction,
		Source:             source,
		Destination:        destination,
		TotalBytes:         source.SizeBytes,
		PartSizeBytes:      partSizeBytes,
		PartCount:          count,
		TemporaryLocalPath: strings.TrimSpace(temporaryLocalPath),
		CreatedAt:          now.UTC(),
		UpdatedAt:          now.UTC(),
	}
	if err := plan.Validate(); err != nil {
		return TransferPlan{}, nil, err
	}

	parts := make([]TransferPart, 0, count)
	var offset int64
	for number := 1; number <= count; number++ {
		size := partSizeBytes
		if remaining := source.SizeBytes - offset; remaining < size {
			size = remaining
		}
		if source.SizeBytes == 0 {
			size = 0
		}
		part := TransferPart{
			JobID:       job.ID,
			Number:      number,
			OffsetBytes: offset,
			SizeBytes:   size,
			Status:      PartPending,
			UpdatedAt:   now.UTC(),
		}
		if err := part.Validate(); err != nil {
			return TransferPlan{}, nil, fmt.Errorf("create transfer part %d: %w", number, err)
		}
		parts = append(parts, part)
		offset += size
	}
	return plan, parts, nil
}

func partCount(totalBytes int64, partSizeBytes int64) int {
	if totalBytes == 0 {
		return 1
	}
	if totalBytes < 0 || partSizeBytes <= 0 {
		return 0
	}
	count := totalBytes / partSizeBytes
	if totalBytes%partSizeBytes != 0 {
		count++
	}
	if count > MaxTransferParts {
		return MaxTransferParts + 1
	}
	return int(count)
}

func ceilDiv(value int64, divisor int) int64 {
	result := value / int64(divisor)
	if value%int64(divisor) != 0 {
		result++
	}
	return result
}
