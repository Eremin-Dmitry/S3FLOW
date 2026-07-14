package main

import (
	"fmt"
	"os"

	"github.com/Eremin-Dmitry/s3flow/internal/app"
	"github.com/Eremin-Dmitry/s3flow/internal/build"
)

func main() {
	if err := app.Run(os.Args[1:], os.Stdout, os.Stderr, build.Current()); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
