package release

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ArchiveOptions describes one deterministic binary release archive.
type ArchiveOptions struct {
	InputPath      string
	OutputPath     string
	BinaryName     string
	SourceDateUnix int64
}

// CreateArchive writes a deterministic tar.gz containing one executable.
func CreateArchive(options ArchiveOptions) (resultErr error) {
	inputPath, outputPath, err := validateArchiveOptions(options)
	if err != nil {
		return err
	}
	inputInfo, err := os.Lstat(inputPath)
	if err != nil {
		return fmt.Errorf("inspect release binary: %w", err)
	}
	if !inputInfo.Mode().IsRegular() {
		return errors.New("release input must be a regular file")
	}
	input, err := os.Open(inputPath)
	if err != nil {
		return fmt.Errorf("open release binary: %w", err)
	}
	defer func() {
		resultErr = errors.Join(resultErr, input.Close())
	}()
	openedInfo, err := input.Stat()
	if err != nil {
		return fmt.Errorf("stat release binary: %w", err)
	}
	if !os.SameFile(inputInfo, openedInfo) {
		return errors.New("release input changed while it was opened")
	}

	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		return fmt.Errorf("create release directory: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(outputPath), ".s3flow-archive-*")
	if err != nil {
		return fmt.Errorf("create temporary release archive: %w", err)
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
	if err := temporary.Chmod(0o644); err != nil {
		return fmt.Errorf("set release archive permissions: %w", err)
	}

	modifiedAt := time.Unix(options.SourceDateUnix, 0).UTC()
	compressor := gzip.NewWriter(temporary)
	compressor.Name = ""
	compressor.Comment = ""
	compressor.ModTime = modifiedAt
	compressor.OS = 255
	archive := tar.NewWriter(compressor)
	header := &tar.Header{
		Name:       options.BinaryName,
		Mode:       0o755,
		Size:       openedInfo.Size(),
		ModTime:    modifiedAt,
		Typeflag:   tar.TypeReg,
		AccessTime: time.Time{},
		ChangeTime: time.Time{},
		Uid:        0,
		Gid:        0,
		Format:     tar.FormatUSTAR,
	}
	if err := archive.WriteHeader(header); err != nil {
		return fmt.Errorf("write release archive header: %w", err)
	}
	if _, err := io.CopyN(archive, input, openedInfo.Size()); err != nil {
		return fmt.Errorf("write release binary: %w", err)
	}
	if err := archive.Close(); err != nil {
		return fmt.Errorf("finish tar archive: %w", err)
	}
	if err := compressor.Close(); err != nil {
		return fmt.Errorf("finish compressed archive: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		return fmt.Errorf("sync release archive: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close release archive: %w", err)
	}
	temporary = nil
	if err := os.Rename(temporaryPath, outputPath); err != nil {
		return fmt.Errorf("publish release archive: %w", err)
	}
	return nil
}

func validateArchiveOptions(options ArchiveOptions) (string, string, error) {
	if strings.TrimSpace(options.InputPath) == "" {
		return "", "", errors.New("release input path cannot be empty")
	}
	if strings.TrimSpace(options.OutputPath) == "" {
		return "", "", errors.New("release output path cannot be empty")
	}
	if strings.TrimSpace(options.BinaryName) == "" ||
		options.BinaryName != filepath.Base(options.BinaryName) ||
		options.BinaryName == "." {
		return "", "", errors.New("release binary name must be a base name")
	}
	inputPath, err := filepath.Abs(filepath.Clean(options.InputPath))
	if err != nil {
		return "", "", fmt.Errorf("resolve release input: %w", err)
	}
	outputPath, err := filepath.Abs(filepath.Clean(options.OutputPath))
	if err != nil {
		return "", "", fmt.Errorf("resolve release output: %w", err)
	}
	if inputPath == outputPath {
		return "", "", errors.New("release input and output paths must differ")
	}
	return inputPath, outputPath, nil
}
