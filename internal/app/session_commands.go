package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"text/tabwriter"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/scheduler"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

func runSessionsCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	cfg config.Config,
) error {
	flags := flag.NewFlagSet("sessions", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	jsonOutput := flags.Bool("json", false, "JSON output")
	if err := flags.Parse(args); err != nil || len(flags.Args()) != 0 {
		return usageError("usage: s3flow sessions [--json]")
	}
	registry, err := session.NewRegistry(cfg.StateDir)
	if err != nil {
		return err
	}
	records, err := registry.List(ctx)
	if err != nil {
		return err
	}
	if *jsonOutput {
		return writeJSON(stdout, records)
	}
	writer := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(writer, "JOB\tSESSION\tJOB STATUS\tPID\tPROGRESS\tUPDATED")
	for _, record := range records {
		_, _ = fmt.Fprintf(
			writer,
			"%s\t%s\t%s\t%d\t%s\t%s\n",
			record.JobID,
			record.State,
			record.JobStatus,
			record.PID,
			formatSessionProgress(record.Progress),
			record.UpdatedAt.UTC().Format(time.RFC3339),
		)
	}
	return writer.Flush()
}

func runAttachCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	cfg config.Config,
	store *sqlite.Store,
) error {
	flags := flag.NewFlagSet("attach", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	jsonOutput := flags.Bool("json", false, "emit newline-delimited JSON snapshots")
	if err := flags.Parse(args); err != nil || len(flags.Args()) != 1 {
		return usageError("usage: s3flow attach <job-id> [--json]")
	}
	jobID := jobs.ID(flags.Args()[0])
	registry, err := session.NewRegistry(cfg.StateDir)
	if err != nil {
		return err
	}
	record, err := registry.Read(ctx, jobID)
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			return exitError(ExitNotFound, err)
		}
		return err
	}

	if record.State != session.StateStopped {
		watchErr := watchSessionWithStartupRetry(
			ctx,
			record,
			func(snapshot session.Snapshot) error {
				if *jsonOutput {
					encoder := json.NewEncoder(stdout)
					return encoder.Encode(snapshot)
				}
				_, writeErr := fmt.Fprintf(
					stdout,
					"job %s %s %s%s\n",
					snapshot.Job.ID,
					snapshot.Job.Status,
					formatProgress(snapshot.Job),
					formatAdaptive(snapshot.Adaptive),
				)
				return writeErr
			},
		)
		if watchErr == nil || errors.Is(watchErr, context.Canceled) {
			return nil
		}
		// A short transfer can finish between reading the record and dialing
		// its socket. Fall through to the durable final snapshot.
	}
	job, err := store.FindJobByID(context.WithoutCancel(ctx), jobID)
	if err != nil {
		return classifyRepositoryError(err)
	}
	if *jsonOutput {
		return writeJSON(stdout, session.Snapshot{
			Job:      job,
			PID:      record.PID,
			SentAt:   record.UpdatedAt,
			Adaptive: record.Adaptive,
		})
	}
	_, _ = fmt.Fprintf(
		stdout,
		"job %s %s %s%s\n",
		job.ID,
		job.Status,
		formatProgress(job),
		formatAdaptive(record.Adaptive),
	)
	if record.Error != "" {
		_, _ = fmt.Fprintf(stdout, "session error: %s\n", record.Error)
	}
	return nil
}

func formatAdaptive(snapshot *adaptive.Snapshot) string {
	if snapshot == nil {
		return ""
	}
	return " concurrency=" + strconv.Itoa(snapshot.Current) +
		" throughput=" + strconv.FormatFloat(snapshot.EWMABytesPerSecond, 'f', 0, 64) +
		"B/s"
}

func watchSessionWithStartupRetry(
	ctx context.Context,
	record session.Record,
	onSnapshot func(session.Snapshot) error,
) error {
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for {
		err := session.Watch(ctx, record.SocketPath, onSnapshot)
		if err == nil || ctx.Err() != nil {
			return err
		}
		lastErr = err
		if time.Now().After(deadline) {
			return fmt.Errorf(
				"attach to job %s (log %s): %w",
				record.JobID,
				record.LogPath,
				lastErr,
			)
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func runWorkerCommand(
	ctx context.Context,
	args []string,
	logger *slog.Logger,
	cfg config.Config,
	store *sqlite.Store,
	loadBackend backendLoader,
) (resultErr error) {
	if len(args) != 1 {
		return usageError("invalid internal worker invocation")
	}
	jobID := jobs.ID(args[0])
	registry, err := session.NewRegistry(cfg.StateDir)
	if err != nil {
		return err
	}
	record, err := registry.Read(ctx, jobID)
	if err != nil {
		return fmt.Errorf("read worker session: %w", err)
	}
	job, err := store.FindJobByID(ctx, jobID)
	if err != nil {
		return classifyRepositoryError(err)
	}

	server, err := session.Listen(record.SocketPath, os.Getpid())
	if err != nil {
		_, _ = registry.Finish(
			context.WithoutCancel(ctx),
			job,
			err,
			time.Now().UTC(),
		)
		return err
	}
	defer func() {
		resultErr = errors.Join(resultErr, server.Close())
	}()
	serverCtx, cancelServer := context.WithCancel(ctx)
	defer cancelServer()
	serverResult := make(chan error, 1)
	go func() {
		serverResult <- server.Serve(serverCtx)
	}()

	report := func(updated jobs.Job) {
		if _, updateErr := registry.UpdateJob(
			context.WithoutCancel(ctx),
			updated,
			time.Now().UTC(),
		); updateErr != nil {
			logger.Warn("failed to update session record", "error", updateErr)
		}
		if !updated.Status.IsTerminal() && updated.Status != jobs.StatusPaused {
			server.Publish(updated)
		}
	}
	adaptiveReport := adaptiveLogObserver(logger, func(snapshot adaptive.Snapshot) {
		if _, updateErr := registry.UpdateAdaptive(
			context.WithoutCancel(ctx),
			jobID,
			snapshot,
			time.Now().UTC(),
		); updateErr != nil {
			logger.Warn(
				"failed to update adaptive session telemetry",
				"job_id", jobID,
				"error", updateErr,
			)
		}
		server.PublishAdaptive(snapshot)
	})
	transferRuntime, err := newRuntime(
		ctx,
		cfg,
		store,
		loadBackend,
		logger,
		report,
		adaptiveReport,
	)
	if err != nil {
		_, _ = registry.Finish(
			context.WithoutCancel(ctx),
			job,
			err,
			time.Now().UTC(),
		)
		return err
	}
	if _, err := registry.MarkRunning(
		ctx,
		job,
		os.Getpid(),
		time.Now().UTC(),
	); err != nil {
		return err
	}
	server.Publish(job)

	runErr := transferRuntime.scheduler.Run(ctx, jobID)
	latest, findErr := store.FindJobByID(context.WithoutCancel(ctx), jobID)
	if findErr == nil {
		job = latest
	}
	finishErr := error(nil)
	if findErr == nil {
		_, finishErr = registry.Finish(
			context.WithoutCancel(ctx),
			job,
			normalizeWorkerError(runErr),
			time.Now().UTC(),
		)
	}
	if findErr == nil {
		server.Publish(job)
	}
	cancelServer()
	serveErr := <-serverResult
	if errors.Is(runErr, scheduler.ErrPaused) ||
		errors.Is(runErr, scheduler.ErrCancelled) {
		runErr = nil
	}
	return errors.Join(runErr, findErr, finishErr, serveErr)
}

func normalizeWorkerError(err error) error {
	if errors.Is(err, scheduler.ErrPaused) ||
		errors.Is(err, scheduler.ErrCancelled) {
		return nil
	}
	return err
}

func formatSessionProgress(progress jobs.Progress) string {
	percentage := int64(0)
	if progress.TotalBytes > 0 {
		percentage = progress.TransferredBytes * 100 / progress.TotalBytes
	}
	return strconv.FormatInt(progress.TransferredBytes, 10) + "/" +
		strconv.FormatInt(progress.TotalBytes, 10) + " (" +
		strconv.FormatInt(percentage, 10) + "%)"
}
