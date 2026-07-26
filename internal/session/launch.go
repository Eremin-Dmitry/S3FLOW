package session

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

func Launch(
	ctx context.Context,
	registry *Registry,
	jobID jobs.ID,
	executable string,
	environment []string,
	now time.Time,
) (Record, error) {
	if ctx == nil {
		return Record{}, errors.New("session launch context is nil")
	}
	if registry == nil {
		return Record{}, errors.New("session registry is nil")
	}
	if executable == "" {
		return Record{}, errors.New("session executable cannot be empty")
	}
	absoluteExecutable, err := filepath.Abs(filepath.Clean(executable))
	if err != nil {
		return Record{}, fmt.Errorf("resolve session executable: %w", err)
	}
	info, err := os.Stat(absoluteExecutable)
	if err != nil {
		return Record{}, fmt.Errorf("inspect session executable: %w", err)
	}
	if !info.Mode().IsRegular() {
		return Record{}, errors.New("session executable must be a regular file")
	}
	record, err := registry.Prepare(ctx, jobID, now)
	if err != nil {
		return Record{}, err
	}
	logFile, err := os.OpenFile(record.LogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		_, _ = registry.FailStart(
			context.WithoutCancel(ctx),
			jobID,
			err,
			time.Now().UTC(),
		)
		return Record{}, fmt.Errorf("open session log: %w", err)
	}
	defer logFile.Close()

	command := exec.Command(absoluteExecutable, "__worker", string(jobID))
	command.Env = append([]string(nil), environment...)
	command.Stdout = logFile
	command.Stderr = logFile
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := command.Start(); err != nil {
		_, _ = registry.FailStart(
			context.WithoutCancel(ctx),
			jobID,
			err,
			time.Now().UTC(),
		)
		return Record{}, fmt.Errorf("start session worker: %w", err)
	}
	record, err = registry.SetPID(ctx, jobID, command.Process.Pid, time.Now().UTC())
	if err != nil {
		_ = command.Process.Kill()
		_ = command.Wait()
		_, _ = registry.FailStart(
			context.WithoutCancel(ctx),
			jobID,
			err,
			time.Now().UTC(),
		)
		return Record{}, fmt.Errorf("persist session worker PID: %w", err)
	}
	if err := command.Process.Release(); err != nil {
		_ = command.Process.Kill()
		_, _ = registry.FailStart(
			context.WithoutCancel(ctx),
			jobID,
			err,
			time.Now().UTC(),
		)
		return Record{}, fmt.Errorf("detach session worker: %w", err)
	}
	return record, nil
}
