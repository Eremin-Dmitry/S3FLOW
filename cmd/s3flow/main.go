package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/Eremin-Dmitry/s3flow/internal/app"
	"github.com/Eremin-Dmitry/s3flow/internal/build"
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()
	if err := app.RunContext(ctx, os.Args[1:], os.Stdout, os.Stderr, build.Current()); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(app.ExitCode(err))
	}
}
