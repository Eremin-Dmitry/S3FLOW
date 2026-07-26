package app

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/tui"
)

func runTUICommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	logger *slog.Logger,
	cfg config.Config,
	store *sqlite.Store,
	loadBackend backendLoader,
) error {
	flags := flag.NewFlagSet("tui", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	interval := flags.Duration("interval", 250*time.Millisecond, "refresh interval")
	noColor := flags.Bool("no-color", false, "disable ANSI colors")
	once := flags.Bool("once", false, "render one non-interactive frame")
	if err := flags.Parse(args); err != nil || len(flags.Args()) != 0 {
		return usageError("usage: s3flow tui [--interval DURATION] [--no-color] [--once]")
	}
	registry, err := session.NewRegistry(cfg.StateDir)
	if err != nil {
		return err
	}
	backend := &appTUIBackend{
		cfg:         cfg,
		store:       store,
		registry:    registry,
		loadBackend: loadBackend,
		logger:      logger,
	}
	options := tui.DefaultOptions()
	options.Interval = *interval
	options.Color = !*noColor && !*once
	options.Once = *once
	return tui.Run(ctx, os.Stdin, stdout, backend, options)
}

type appTUIBackend struct {
	cfg         config.Config
	store       *sqlite.Store
	registry    *session.Registry
	loadBackend func(context.Context, config.Config) (objectstore.Backend, error)
	logger      *slog.Logger
}

func (b *appTUIBackend) Snapshot(ctx context.Context) ([]tui.Entry, error) {
	listed, err := b.store.ListJobs(ctx, jobs.ListFilter{})
	if err != nil {
		return nil, err
	}
	records, err := b.registry.List(ctx)
	if err != nil {
		return nil, err
	}
	byJobID := make(map[jobs.ID]session.Record, len(records))
	for _, record := range records {
		byJobID[record.JobID] = record
	}
	entries := make([]tui.Entry, 0, len(listed))
	for _, job := range listed {
		record := byJobID[job.ID]
		concurrency := 0
		if record.Adaptive != nil {
			concurrency = record.Adaptive.Current
		}
		entries = append(entries, tui.Entry{
			Job:          job,
			SessionState: string(record.State),
			SessionPID:   record.PID,
			Concurrency:  concurrency,
			Source:       formatLocation(job.Source),
			Destination:  formatLocation(job.Destination),
		})
	}
	return entries, nil
}

func (b *appTUIBackend) Apply(
	ctx context.Context,
	action tui.Action,
	jobID jobs.ID,
) error {
	switch action {
	case tui.ActionPause:
		return runPauseCommand(ctx, []string{string(jobID)}, io.Discard, b.store)
	case tui.ActionResume, tui.ActionRetry, tui.ActionCancel:
	default:
		return usageError("unsupported TUI action %q", action)
	}

	transferRuntime, err := newRuntime(
		ctx,
		b.cfg,
		b.store,
		b.loadBackend,
		b.logger,
		nil,
		nil,
	)
	if err != nil {
		return err
	}
	switch action {
	case tui.ActionResume:
		return runResumeOrRetry(
			ctx,
			[]string{"--background", string(jobID)},
			io.Discard,
			transferRuntime,
			jobs.StatusPaused,
		)
	case tui.ActionRetry:
		return runResumeOrRetry(
			ctx,
			[]string{"--background", string(jobID)},
			io.Discard,
			transferRuntime,
			jobs.StatusFailed,
		)
	case tui.ActionCancel:
		return runCancelCommand(
			ctx,
			[]string{string(jobID)},
			io.Discard,
			transferRuntime,
		)
	default:
		return usageError("unsupported TUI action %q", action)
	}
}
