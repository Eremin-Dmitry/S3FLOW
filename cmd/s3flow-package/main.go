package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/Eremin-Dmitry/s3flow/internal/release"
)

func main() {
	var options release.ArchiveOptions
	flag.StringVar(&options.InputPath, "input", "", "path to the built s3flow binary")
	flag.StringVar(&options.OutputPath, "output", "", "path to the output tar.gz")
	flag.StringVar(&options.BinaryName, "name", "s3flow", "binary name inside the archive")
	flag.Int64Var(
		&options.SourceDateUnix,
		"source-date-epoch",
		0,
		"Unix timestamp used for all archive metadata",
	)
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "s3flow-package does not accept positional arguments")
		os.Exit(2)
	}
	if err := release.CreateArchive(options); err != nil {
		fmt.Fprintf(os.Stderr, "create release archive: %v\n", err)
		os.Exit(1)
	}
}
