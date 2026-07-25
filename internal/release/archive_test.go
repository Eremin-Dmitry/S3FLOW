package release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCreateArchiveIsDeterministic(t *testing.T) {
	directory := t.TempDir()
	inputPath := filepath.Join(directory, "input")
	firstPath := filepath.Join(directory, "first.tar.gz")
	secondPath := filepath.Join(directory, "second.tar.gz")
	content := []byte("deterministic s3flow binary")
	if err := os.WriteFile(inputPath, content, 0o700); err != nil {
		t.Fatalf("write input: %v", err)
	}
	options := ArchiveOptions{
		InputPath:      inputPath,
		OutputPath:     firstPath,
		BinaryName:     "s3flow",
		SourceDateUnix: 1_700_000_000,
	}
	if err := CreateArchive(options); err != nil {
		t.Fatalf("CreateArchive first call returned error: %v", err)
	}
	options.OutputPath = secondPath
	if err := CreateArchive(options); err != nil {
		t.Fatalf("CreateArchive second call returned error: %v", err)
	}
	first, err := os.ReadFile(firstPath)
	if err != nil {
		t.Fatalf("read first archive: %v", err)
	}
	second, err := os.ReadFile(secondPath)
	if err != nil {
		t.Fatalf("read second archive: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("archives from identical inputs differ")
	}

	compressor, err := gzip.NewReader(bytes.NewReader(first))
	if err != nil {
		t.Fatalf("open gzip: %v", err)
	}
	defer compressor.Close()
	if !compressor.ModTime.Equal(time.Unix(options.SourceDateUnix, 0).UTC()) {
		t.Fatalf("gzip modification time = %s", compressor.ModTime)
	}
	archive := tar.NewReader(compressor)
	header, err := archive.Next()
	if err != nil {
		t.Fatalf("read tar header: %v", err)
	}
	if header.Name != "s3flow" ||
		header.Mode != 0o755 ||
		header.Uid != 0 ||
		header.Gid != 0 ||
		!header.ModTime.Equal(time.Unix(options.SourceDateUnix, 0).UTC()) {
		t.Fatalf("unexpected deterministic metadata: %+v", header)
	}
	extracted, err := io.ReadAll(archive)
	if err != nil {
		t.Fatalf("read archived binary: %v", err)
	}
	if !bytes.Equal(extracted, content) {
		t.Fatalf("archived content = %q, want %q", extracted, content)
	}
	if _, err := archive.Next(); err != io.EOF {
		t.Fatalf("archive contains extra entries: %v", err)
	}
}

func TestCreateArchiveRejectsUnsafeInputs(t *testing.T) {
	directory := t.TempDir()
	inputPath := filepath.Join(directory, "input")
	if err := os.WriteFile(inputPath, []byte("binary"), 0o600); err != nil {
		t.Fatalf("write input: %v", err)
	}
	cases := []ArchiveOptions{
		{OutputPath: filepath.Join(directory, "out.tar.gz"), BinaryName: "s3flow"},
		{InputPath: inputPath, BinaryName: "s3flow"},
		{InputPath: inputPath, OutputPath: inputPath, BinaryName: "s3flow"},
		{InputPath: inputPath, OutputPath: filepath.Join(directory, "out.tar.gz"), BinaryName: "../s3flow"},
	}
	for _, options := range cases {
		if err := CreateArchive(options); err == nil {
			t.Fatalf("CreateArchive(%+v) unexpectedly succeeded", options)
		}
	}
}
