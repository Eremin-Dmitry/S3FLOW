package download

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

func openTemporaryFile(
	plan jobs.TransferPlan,
) (*os.File, error) {
	path := plan.TemporaryLocalPath
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: path %q is not a regular file", ErrTemporaryFile, path)
		}
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return nil, fmt.Errorf("open download temporary file: %w", err)
		}
		openedInfo, statErr := file.Stat()
		if statErr != nil {
			_ = file.Close()
			return nil, fmt.Errorf("stat opened download temporary file: %w", statErr)
		}
		if !os.SameFile(info, openedInfo) {
			_ = file.Close()
			return nil, fmt.Errorf("%w: path changed while it was opened", ErrTemporaryFile)
		}
		if err := rejectDestinationAlias(file, plan.Destination.Location.Path); err != nil {
			_ = file.Close()
			return nil, err
		}
		if err := file.Chmod(0o600); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("secure download temporary file permissions: %w", err)
		}
		if err := file.Truncate(plan.TotalBytes); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("size download temporary file: %w", err)
		}
		return file, nil
	case errors.Is(err, os.ErrNotExist):
		file, createErr := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if createErr != nil {
			return nil, fmt.Errorf("create download temporary file: %w", createErr)
		}
		if err := file.Truncate(plan.TotalBytes); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("size download temporary file: %w", err)
		}
		return file, nil
	default:
		return nil, fmt.Errorf("inspect download temporary file: %w", err)
	}
}

func rejectDestinationAlias(file *os.File, destinationPath string) error {
	destinationInfo, err := os.Lstat(destinationPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect download destination: %w", err)
	}
	temporaryInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat download temporary file: %w", err)
	}
	if os.SameFile(destinationInfo, temporaryInfo) {
		return fmt.Errorf("%w: temporary path aliases the destination", ErrTemporaryFile)
	}
	return nil
}

func verifyTemporaryPath(file *os.File, path string) error {
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("%w: inspect path before promotion: %v", ErrTemporaryFile, err)
	}
	if !pathInfo.Mode().IsRegular() {
		return fmt.Errorf("%w: temporary path is no longer a regular file", ErrTemporaryFile)
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat temporary file before promotion: %w", err)
	}
	if !os.SameFile(pathInfo, fileInfo) {
		return fmt.Errorf("%w: temporary path was replaced before promotion", ErrTemporaryFile)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("open download destination directory: %w", err)
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return fmt.Errorf("sync download destination directory: %w", err)
	}
	return nil
}
