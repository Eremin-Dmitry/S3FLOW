package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

const recordVersion = 1

var ErrNotFound = errors.New("session not found")

type State string

const (
	StateStarting State = "starting"
	StateRunning  State = "running"
	StateStopped  State = "stopped"
)

type Record struct {
	Version    int                `json:"version"`
	JobID      jobs.ID            `json:"job_id"`
	PID        int                `json:"pid"`
	State      State              `json:"state"`
	SocketPath string             `json:"socket_path"`
	LogPath    string             `json:"log_path"`
	JobStatus  jobs.Status        `json:"job_status,omitempty"`
	Progress   jobs.Progress      `json:"progress"`
	StartedAt  time.Time          `json:"started_at"`
	UpdatedAt  time.Time          `json:"updated_at"`
	FinishedAt time.Time          `json:"finished_at,omitempty"`
	Error      string             `json:"error,omitempty"`
	Adaptive   *adaptive.Snapshot `json:"adaptive,omitempty"`
}

func (r Record) Validate() error {
	if r.Version != recordVersion {
		return fmt.Errorf("unsupported session record version %d", r.Version)
	}
	if err := validateJobID(r.JobID); err != nil {
		return err
	}
	if r.PID < 0 {
		return errors.New("session PID cannot be negative")
	}
	switch r.State {
	case StateStarting, StateRunning, StateStopped:
	default:
		return fmt.Errorf("unsupported session state %q", r.State)
	}
	if !filepath.IsAbs(r.SocketPath) || !filepath.IsAbs(r.LogPath) {
		return errors.New("session socket and log paths must be absolute")
	}
	if r.StartedAt.IsZero() || r.UpdatedAt.IsZero() {
		return errors.New("session timestamps cannot be zero")
	}
	if r.UpdatedAt.Before(r.StartedAt) {
		return errors.New("session update cannot precede its start")
	}
	if r.State == StateStopped {
		if r.FinishedAt.IsZero() || r.FinishedAt.Before(r.StartedAt) {
			return errors.New("stopped session requires a valid finish time")
		}
	} else if !r.FinishedAt.IsZero() {
		return errors.New("active session cannot have a finish time")
	}
	if r.JobStatus != "" {
		if err := r.JobStatus.Validate(); err != nil {
			return err
		}
	}
	if r.Adaptive != nil {
		if err := r.Adaptive.Validate(); err != nil {
			return fmt.Errorf("adaptive telemetry: %w", err)
		}
		if r.Adaptive.TransferID != string(r.JobID) {
			return errors.New("adaptive telemetry belongs to a different job")
		}
	}
	return r.Progress.Validate()
}

type Registry struct {
	directory string
	lockPath  string
}

func NewRegistry(stateDir string) (*Registry, error) {
	if strings.TrimSpace(stateDir) == "" {
		return nil, errors.New("session state directory cannot be empty")
	}
	absolute, err := filepath.Abs(filepath.Clean(stateDir))
	if err != nil {
		return nil, fmt.Errorf("resolve session state directory: %w", err)
	}
	directory := filepath.Join(absolute, "sessions")
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("create session directory: %w", err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return nil, fmt.Errorf("secure session directory: %w", err)
	}
	return &Registry{
		directory: directory,
		lockPath:  filepath.Join(directory, ".lock"),
	}, nil
}

func (r *Registry) Prepare(ctx context.Context, jobID jobs.ID, now time.Time) (Record, error) {
	if now.IsZero() {
		return Record{}, errors.New("session start time cannot be zero")
	}
	if err := validateJobID(jobID); err != nil {
		return Record{}, err
	}
	record := Record{
		Version:    recordVersion,
		JobID:      jobID,
		State:      StateStarting,
		SocketPath: socketPath(r.directory, jobID),
		LogPath:    filepath.Join(r.directory, string(jobID)+".log"),
		StartedAt:  now.UTC(),
		UpdatedAt:  now.UTC(),
	}
	err := r.withLock(ctx, func() error {
		existing, readErr := r.readUnlocked(jobID)
		if readErr == nil && existing.State != StateStopped {
			return fmt.Errorf("job %s already has an active session", jobID)
		}
		if readErr != nil && !errors.Is(readErr, ErrNotFound) {
			return readErr
		}
		return r.writeUnlocked(record)
	})
	return record, err
}

func (r *Registry) SetPID(
	ctx context.Context,
	jobID jobs.ID,
	pid int,
	now time.Time,
) (Record, error) {
	if pid <= 0 {
		return Record{}, errors.New("session PID must be positive")
	}
	return r.mutate(ctx, jobID, func(record *Record) error {
		record.PID = pid
		record.UpdatedAt = monotonicTime(now, record.UpdatedAt)
		return nil
	})
}

func (r *Registry) MarkRunning(
	ctx context.Context,
	job jobs.Job,
	pid int,
	now time.Time,
) (Record, error) {
	if pid <= 0 {
		return Record{}, errors.New("session PID must be positive")
	}
	return r.mutate(ctx, job.ID, func(record *Record) error {
		record.PID = pid
		record.State = StateRunning
		record.JobStatus = job.Status
		record.Progress = job.Progress
		record.Error = ""
		record.FinishedAt = time.Time{}
		record.UpdatedAt = monotonicTime(now, record.UpdatedAt)
		return nil
	})
}

func (r *Registry) UpdateJob(
	ctx context.Context,
	job jobs.Job,
	now time.Time,
) (Record, error) {
	return r.mutate(ctx, job.ID, func(record *Record) error {
		record.JobStatus = job.Status
		record.Progress = job.Progress
		record.UpdatedAt = monotonicTime(now, record.UpdatedAt)
		return nil
	})
}

func (r *Registry) UpdateAdaptive(
	ctx context.Context,
	jobID jobs.ID,
	snapshot adaptive.Snapshot,
	now time.Time,
) (Record, error) {
	if err := snapshot.Validate(); err != nil {
		return Record{}, err
	}
	if snapshot.TransferID != string(jobID) {
		return Record{}, errors.New("adaptive telemetry belongs to a different job")
	}
	return r.mutate(ctx, jobID, func(record *Record) error {
		if record.Adaptive != nil &&
			observationCount(*record.Adaptive) > observationCount(snapshot) {
			return nil
		}
		copy := snapshot
		record.Adaptive = &copy
		record.UpdatedAt = monotonicTime(now, record.UpdatedAt)
		return nil
	})
}

func observationCount(snapshot adaptive.Snapshot) int64 {
	return snapshot.SuccessfulTasks + snapshot.FailedAttempts
}

func (r *Registry) Finish(
	ctx context.Context,
	job jobs.Job,
	runErr error,
	now time.Time,
) (Record, error) {
	return r.mutate(ctx, job.ID, func(record *Record) error {
		finishedAt := monotonicTime(now, record.UpdatedAt)
		record.State = StateStopped
		record.JobStatus = job.Status
		record.Progress = job.Progress
		record.UpdatedAt = finishedAt
		record.FinishedAt = finishedAt
		if runErr != nil {
			record.Error = strings.TrimSpace(runErr.Error())
		} else {
			record.Error = ""
		}
		return nil
	})
}

func (r *Registry) FailStart(
	ctx context.Context,
	jobID jobs.ID,
	startErr error,
	now time.Time,
) (Record, error) {
	if startErr == nil {
		return Record{}, errors.New("session start failure cannot be nil")
	}
	return r.mutate(ctx, jobID, func(record *Record) error {
		finishedAt := monotonicTime(now, record.UpdatedAt)
		record.State = StateStopped
		record.UpdatedAt = finishedAt
		record.FinishedAt = finishedAt
		record.Error = strings.TrimSpace(startErr.Error())
		return nil
	})
}

func (r *Registry) Read(ctx context.Context, jobID jobs.ID) (Record, error) {
	if err := validateJobID(jobID); err != nil {
		return Record{}, err
	}
	var record Record
	err := r.withLock(ctx, func() error {
		var readErr error
		record, readErr = r.readUnlocked(jobID)
		return readErr
	})
	return record, err
}

func (r *Registry) List(ctx context.Context) ([]Record, error) {
	var result []Record
	err := r.withLock(ctx, func() error {
		entries, err := os.ReadDir(r.directory)
		if err != nil {
			return err
		}
		result = make([]Record, 0)
		for _, entry := range entries {
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
				continue
			}
			jobID := jobs.ID(strings.TrimSuffix(entry.Name(), ".json"))
			record, err := r.readUnlocked(jobID)
			if err != nil {
				return fmt.Errorf("read session %s: %w", jobID, err)
			}
			result = append(result, record)
		}
		sort.Slice(result, func(i, j int) bool {
			if result[i].StartedAt.Equal(result[j].StartedAt) {
				return result[i].JobID < result[j].JobID
			}
			return result[i].StartedAt.After(result[j].StartedAt)
		})
		return nil
	})
	return result, err
}

func (r *Registry) mutate(
	ctx context.Context,
	jobID jobs.ID,
	change func(*Record) error,
) (Record, error) {
	if change == nil {
		return Record{}, errors.New("session mutation is nil")
	}
	var record Record
	err := r.withLock(ctx, func() error {
		current, err := r.readUnlocked(jobID)
		if err != nil {
			return err
		}
		if err := change(&current); err != nil {
			return err
		}
		if err := r.writeUnlocked(current); err != nil {
			return err
		}
		record = current
		return nil
	})
	return record, err
}

func (r *Registry) readUnlocked(jobID jobs.ID) (Record, error) {
	content, err := os.ReadFile(r.recordPath(jobID))
	if errors.Is(err, os.ErrNotExist) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, err
	}
	var record Record
	if err := json.Unmarshal(content, &record); err != nil {
		return Record{}, fmt.Errorf("decode session record: %w", err)
	}
	if err := record.Validate(); err != nil {
		return Record{}, fmt.Errorf("validate session record: %w", err)
	}
	return record, nil
}

func (r *Registry) writeUnlocked(record Record) (resultErr error) {
	if err := record.Validate(); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(r.directory, ".session-*")
	if err != nil {
		return err
	}
	temporaryPath := temporary.Name()
	defer func() {
		if temporary != nil {
			resultErr = errors.Join(resultErr, temporary.Close())
		}
		if resultErr != nil {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := temporary.Chmod(0o600); err != nil {
		return err
	}
	encoder := json.NewEncoder(temporary)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(record); err != nil {
		return err
	}
	if err := temporary.Sync(); err != nil {
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	temporary = nil
	if err := os.Rename(temporaryPath, r.recordPath(record.JobID)); err != nil {
		return err
	}
	directory, err := os.Open(r.directory)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func (r *Registry) withLock(ctx context.Context, operation func() error) error {
	if ctx == nil {
		return errors.New("session context is nil")
	}
	if operation == nil {
		return errors.New("session operation is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	lock, err := os.OpenFile(r.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open session registry lock: %w", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("lock session registry: %w", err)
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	if err := ctx.Err(); err != nil {
		return err
	}
	return operation()
}

func (r *Registry) recordPath(jobID jobs.ID) string {
	return filepath.Join(r.directory, string(jobID)+".json")
}

func validateJobID(jobID jobs.ID) error {
	value := string(jobID)
	if strings.TrimSpace(value) == "" || strings.TrimSpace(value) != value {
		return errors.New("session job ID cannot be empty or contain surrounding whitespace")
	}
	for _, character := range value {
		if (character >= 'a' && character <= 'z') ||
			(character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9') ||
			character == '_' ||
			character == '-' {
			continue
		}
		return errors.New("session job ID contains unsupported characters")
	}
	return nil
}

func monotonicTime(now time.Time, previous time.Time) time.Time {
	value := now.UTC()
	if value.IsZero() || value.Before(previous) {
		return previous
	}
	return value
}
