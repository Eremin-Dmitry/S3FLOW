package jobs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Eremin-Dmitry/s3flow/pkg/s3uri"
)

const (
	DefaultPartSizeBytes      int64 = 64 * 1024 * 1024
	DefaultMinConcurrency           = 1
	DefaultInitialConcurrency       = 4
	DefaultMaxConcurrency           = 16
)

// ID is the durable identifier of a transfer job.
type ID string

// NewID creates a random job identifier suitable for local persistence.
func NewID() (ID, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate job id: %w", err)
	}
	return ID("job_" + hex.EncodeToString(raw[:])), nil
}

// Direction describes whether the job moves bytes to or from S3.
type Direction string

const (
	DirectionUpload   Direction = "upload"
	DirectionDownload Direction = "download"
)

func (d Direction) Validate() error {
	switch d {
	case DirectionUpload, DirectionDownload:
		return nil
	default:
		return fmt.Errorf("unsupported transfer direction %q", d)
	}
}

// LocationKind describes the type of transfer endpoint.
type LocationKind string

const (
	LocationLocalPath LocationKind = "local_path"
	LocationS3Object  LocationKind = "s3_object"
)

// Location is a project-owned representation of either a local file path or an S3 object.
// AWS SDK types must not leak into the job domain model.
type Location struct {
	Kind   LocationKind
	Path   string
	Bucket string
	Key    string
}

// LocalPath returns a local filesystem location.
func LocalPath(path string) Location {
	return Location{Kind: LocationLocalPath, Path: strings.TrimSpace(path)}
}

// S3Object returns an S3 object location.
func S3Object(bucket string, key string) Location {
	return Location{Kind: LocationS3Object, Bucket: strings.TrimSpace(bucket), Key: strings.TrimSpace(key)}
}

func (l Location) Validate() error {
	switch l.Kind {
	case LocationLocalPath:
		if strings.TrimSpace(l.Path) == "" {
			return errors.New("local path cannot be empty")
		}
		if l.Bucket != "" || l.Key != "" {
			return errors.New("local path location cannot contain bucket or key")
		}
		return nil
	case LocationS3Object:
		if err := (s3uri.URI{Bucket: l.Bucket, Key: l.Key}).ValidateObject(); err != nil {
			return err
		}
		if l.Path != "" {
			return errors.New("S3 object location cannot contain local path")
		}
		return nil
	default:
		return fmt.Errorf("unsupported location kind %q", l.Kind)
	}
}

// Status describes the current lifecycle state of a transfer job.
type Status string

const (
	StatusPending    Status = "pending"
	StatusRunning    Status = "running"
	StatusPaused     Status = "paused"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusCancelling Status = "cancelling"
	StatusCancelled  Status = "cancelled"
	StatusRecovering Status = "recovering"
)

func (s Status) Validate() error {
	switch s {
	case StatusPending, StatusRunning, StatusPaused, StatusCompleted, StatusFailed,
		StatusCancelling, StatusCancelled, StatusRecovering:
		return nil
	default:
		return fmt.Errorf("unsupported job status %q", s)
	}
}

func (s Status) IsTerminal() bool {
	switch s {
	case StatusCompleted, StatusCancelled:
		return true
	default:
		return false
	}
}

// Progress stores the durable aggregate derived from part-level execution state
// for display by the CLI/TUI and recovery after a restart.
type Progress struct {
	TotalBytes       int64
	TransferredBytes int64
	CompletedParts   int64
	FailedParts      int64
}

func (p Progress) Validate() error {
	if p.TotalBytes < 0 {
		return errors.New("total bytes cannot be negative")
	}
	if p.TransferredBytes < 0 {
		return errors.New("transferred bytes cannot be negative")
	}
	if p.TransferredBytes > p.TotalBytes && p.TotalBytes > 0 {
		return errors.New("transferred bytes cannot exceed total bytes")
	}
	if p.CompletedParts < 0 {
		return errors.New("completed parts cannot be negative")
	}
	if p.FailedParts < 0 {
		return errors.New("failed parts cannot be negative")
	}
	return nil
}

// TransferPolicy contains safety limits for a job. The adaptive controller will
// adjust current concurrency inside these bounds in later milestones.
type TransferPolicy struct {
	PartSizeBytes      int64
	MinConcurrency     int
	InitialConcurrency int
	MaxConcurrency     int
}

func DefaultTransferPolicy() TransferPolicy {
	return TransferPolicy{
		PartSizeBytes:      DefaultPartSizeBytes,
		MinConcurrency:     DefaultMinConcurrency,
		InitialConcurrency: DefaultInitialConcurrency,
		MaxConcurrency:     DefaultMaxConcurrency,
	}
}

func (p TransferPolicy) Validate() error {
	if p.PartSizeBytes <= 0 {
		return errors.New("part size must be positive")
	}
	if p.MinConcurrency <= 0 {
		return errors.New("min concurrency must be positive")
	}
	if p.InitialConcurrency <= 0 {
		return errors.New("initial concurrency must be positive")
	}
	if p.MaxConcurrency <= 0 {
		return errors.New("max concurrency must be positive")
	}
	if p.MinConcurrency > p.MaxConcurrency {
		return errors.New("min concurrency cannot exceed max concurrency")
	}
	if p.InitialConcurrency < p.MinConcurrency || p.InitialConcurrency > p.MaxConcurrency {
		return errors.New("initial concurrency must be within min/max bounds")
	}
	return nil
}

// Job is the durable domain object that represents one upload or download.
type Job struct {
	ID            ID
	Revision      int64
	Direction     Direction
	Source        Location
	Destination   Location
	Status        Status
	Progress      Progress
	Policy        TransferPolicy
	FailureReason string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// NewTransferJob creates a validated pending job with safe defaults.
func NewTransferJob(id ID, direction Direction, source Location, destination Location, now time.Time) (Job, error) {
	if strings.TrimSpace(string(id)) == "" {
		return Job{}, errors.New("job id cannot be empty")
	}
	if now.IsZero() {
		return Job{}, errors.New("creation time cannot be zero")
	}

	job := Job{
		ID:          id,
		Direction:   direction,
		Source:      source,
		Destination: destination,
		Status:      StatusPending,
		Policy:      DefaultTransferPolicy(),
		CreatedAt:   now.UTC(),
		UpdatedAt:   now.UTC(),
	}
	if err := job.Validate(); err != nil {
		return Job{}, err
	}
	return job, nil
}

func (j Job) Validate() error {
	if strings.TrimSpace(string(j.ID)) == "" {
		return errors.New("job id cannot be empty")
	}
	if j.Revision < 0 {
		return errors.New("job revision cannot be negative")
	}
	if err := j.Direction.Validate(); err != nil {
		return err
	}
	if err := j.Source.Validate(); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	if err := j.Destination.Validate(); err != nil {
		return fmt.Errorf("destination: %w", err)
	}
	if err := j.Status.Validate(); err != nil {
		return err
	}
	failureReason := strings.TrimSpace(j.FailureReason)
	if failureReason != j.FailureReason {
		return errors.New("failure reason cannot contain surrounding whitespace")
	}
	if j.Status == StatusFailed && failureReason == "" {
		return errors.New("failed job must include a failure reason")
	}
	if j.Status != StatusFailed && failureReason != "" {
		return errors.New("failure reason can only be set for failed jobs")
	}
	if err := validateDirectionLocations(j.Direction, j.Source, j.Destination); err != nil {
		return err
	}
	if err := j.Progress.Validate(); err != nil {
		return fmt.Errorf("progress: %w", err)
	}
	if j.Status == StatusCompleted && j.Progress.TransferredBytes != j.Progress.TotalBytes {
		return errors.New("completed job must have all bytes transferred")
	}
	if err := j.Policy.Validate(); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	if j.CreatedAt.IsZero() {
		return errors.New("created time cannot be zero")
	}
	if j.UpdatedAt.IsZero() {
		return errors.New("updated time cannot be zero")
	}
	if j.UpdatedAt.Before(j.CreatedAt) {
		return errors.New("updated time cannot be before created time")
	}
	return nil
}

func validateDirectionLocations(direction Direction, source Location, destination Location) error {
	switch direction {
	case DirectionUpload:
		if source.Kind != LocationLocalPath || destination.Kind != LocationS3Object {
			return errors.New("upload jobs must use local source and S3 destination")
		}
	case DirectionDownload:
		if source.Kind != LocationS3Object || destination.Kind != LocationLocalPath {
			return errors.New("download jobs must use S3 source and local destination")
		}
	default:
		return fmt.Errorf("unsupported transfer direction %q", direction)
	}
	return nil
}
