package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/scheduler"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
	"github.com/Eremin-Dmitry/s3flow/pkg/s3uri"
)

func runOperationalCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	logger *slog.Logger,
	cfg config.Config,
	store *sqlite.Store,
	loadBackend backendLoader,
	info build.Info,
) error {
	switch args[0] {
	case "jobs":
		if len(args) < 2 {
			return usageError("usage: s3flow jobs <list|show|recover>")
		}
		if len(args) >= 2 && (args[1] == "list" || args[1] == "show") {
			return runJobsReadCommand(ctx, args[1:], stdout, store)
		}
	case "pause":
		return runPauseCommand(ctx, args[1:], stdout, store)
	case "sessions":
		return runSessionsCommand(ctx, args[1:], stdout, cfg)
	case "attach":
		return runAttachCommand(ctx, args[1:], stdout, cfg, store)
	case "tui":
		return runTUICommand(ctx, args[1:], stdout, logger, cfg, store, loadBackend)
	case "metrics":
		return runMetricsCommand(ctx, args[1:], stdout, logger, cfg, store, info)
	case "__worker":
		return runWorkerCommand(
			ctx,
			args[1:],
			logger,
			cfg,
			store,
			loadBackend,
		)
	}

	reporter := newProgressReporter(stdout)
	transferRuntime, err := newRuntime(
		ctx,
		cfg,
		store,
		loadBackend,
		logger,
		reporter.Report,
		adaptiveLogObserver(logger, nil),
	)
	if err != nil {
		return err
	}
	switch args[0] {
	case "upload":
		return runCreateTransfer(ctx, args[1:], stdout, logger, transferRuntime, jobs.DirectionUpload)
	case "download":
		return runCreateTransfer(ctx, args[1:], stdout, logger, transferRuntime, jobs.DirectionDownload)
	case "jobs":
		return runJobsRecoveryCommand(ctx, args[1:], stdout, transferRuntime)
	case "resume":
		return runResumeOrRetry(ctx, args[1:], stdout, transferRuntime, jobs.StatusPaused)
	case "retry":
		return runResumeOrRetry(ctx, args[1:], stdout, transferRuntime, jobs.StatusFailed)
	case "cancel":
		return runCancelCommand(ctx, args[1:], stdout, transferRuntime)
	default:
		return usageError("unsupported operational command %q", args[0])
	}
}

func runCreateTransfer(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	logger *slog.Logger,
	rt *runtime,
	direction jobs.Direction,
) error {
	flags := flag.NewFlagSet(string(direction), flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	background := flags.Bool("background", false, "run in a detached worker")
	if err := flags.Parse(args); err != nil || len(flags.Args()) != 2 {
		if direction == jobs.DirectionUpload {
			return usageError("usage: s3flow upload [--background] <local-path> <s3://bucket/key>")
		}
		return usageError("usage: s3flow download [--background] <s3://bucket/key> <local-path>")
	}
	args = flags.Args()
	recoverJobs(ctx, logger, rt.scheduler)
	if err := ctx.Err(); err != nil {
		return exitError(ExitInterrupted, err)
	}

	var (
		job jobs.Job
		err error
	)
	switch direction {
	case jobs.DirectionUpload:
		destination, parseErr := s3uri.ParseObject(args[1])
		if parseErr != nil {
			return usageError("invalid upload destination: %v", parseErr)
		}
		job, err = rt.planner.CreateUpload(
			ctx,
			args[0],
			destination.Bucket,
			destination.Key,
		)
	case jobs.DirectionDownload:
		source, parseErr := s3uri.ParseObject(args[0])
		if parseErr != nil {
			return usageError("invalid download source: %v", parseErr)
		}
		job, err = rt.planner.CreateDownload(
			ctx,
			source.Bucket,
			source.Key,
			args[1],
		)
	default:
		return errors.New("unsupported transfer direction")
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return exitError(ExitInterrupted, err)
		}
		return exitError(ExitTransfer, fmt.Errorf("create %s job: %w", direction, err))
	}
	_, _ = fmt.Fprintf(stdout, "created %s job %s\n", direction, job.ID)
	logger.Info(
		"transfer job created",
		"job_id", job.ID,
		"direction", direction,
		"background", *background,
		"total_bytes", job.Progress.TotalBytes,
	)
	if *background {
		record, launchErr := rt.launchBackground(ctx, job.ID)
		if launchErr != nil {
			return exitError(
				ExitTransfer,
				fmt.Errorf("start background job %s: %w", job.ID, launchErr),
			)
		}
		_, _ = fmt.Fprintf(
			stdout,
			"job %s running in background process %d\nattach with: s3flow attach %s\n",
			job.ID,
			record.PID,
			job.ID,
		)
		rt.logger.Info(
			"background transfer launched",
			"job_id", job.ID,
			"pid", record.PID,
		)
		return nil
	}
	return runScheduled(ctx, stdout, rt, job.ID)
}

func runScheduled(
	ctx context.Context,
	stdout io.Writer,
	rt *runtime,
	jobID jobs.ID,
) error {
	rt.logger.Info("transfer execution started", "job_id", jobID)
	err := rt.scheduler.Run(ctx, jobID)
	switch {
	case err == nil:
		job, findErr := rt.store.FindJobByID(context.WithoutCancel(ctx), jobID)
		if findErr == nil {
			_, _ = fmt.Fprintf(stdout, "job %s %s\n", job.ID, job.Status)
			rt.logger.Info(
				"transfer execution finished",
				"job_id", job.ID,
				"direction", job.Direction,
				"status", job.Status,
				"transferred_bytes", job.Progress.TransferredBytes,
			)
		}
		return findErr
	case errors.Is(err, scheduler.ErrPaused):
		_, _ = fmt.Fprintf(stdout, "job %s paused\n", jobID)
		rt.logger.Info("transfer execution paused", "job_id", jobID)
		return nil
	case errors.Is(err, scheduler.ErrCancelled):
		_, _ = fmt.Fprintf(stdout, "job %s cancelled\n", jobID)
		rt.logger.Info("transfer execution cancelled", "job_id", jobID)
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		cause := ctx.Err()
		if cause == nil {
			cause = err
		}
		return exitError(ExitInterrupted, fmt.Errorf("job %s interrupted: %w", jobID, cause))
	case errors.Is(err, jobs.ErrNotFound):
		return exitError(ExitNotFound, err)
	case errors.Is(err, jobs.ErrLeaseHeld),
		errors.Is(err, jobs.ErrLeaseLost),
		errors.Is(err, jobs.ErrConflict):
		rt.logger.Warn("transfer ownership conflict", "job_id", jobID)
		return exitError(ExitConflict, err)
	default:
		rt.logger.Error("transfer execution failed", "job_id", jobID)
		return exitError(ExitTransfer, fmt.Errorf("execute job %s: %w", jobID, err))
	}
}

func runPauseCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	store *sqlite.Store,
) error {
	if len(args) != 1 {
		return usageError("usage: s3flow pause <job-id>")
	}
	job, err := store.FindJobByID(ctx, jobs.ID(args[0]))
	if err != nil {
		return classifyRepositoryError(err)
	}
	if job.Status == jobs.StatusPaused {
		_, _ = fmt.Fprintf(stdout, "job %s paused\n", job.ID)
		return nil
	}
	now := operationTime(time.Now().UTC(), job.UpdatedAt)
	if err := job.Pause(now); err != nil {
		return exitError(ExitConflict, err)
	}
	job, err = store.SaveJob(ctx, job, job.Revision)
	if err != nil {
		return classifyRepositoryError(err)
	}
	_, _ = fmt.Fprintf(stdout, "job %s paused\n", job.ID)
	return nil
}

func runResumeOrRetry(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	rt *runtime,
	required jobs.Status,
) error {
	command := "resume"
	if required == jobs.StatusFailed {
		command = "retry"
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	background := flags.Bool("background", false, "run in a detached worker")
	if err := flags.Parse(args); err != nil || len(flags.Args()) != 1 {
		return usageError("usage: s3flow %s [--background] <job-id>", command)
	}
	job, err := rt.store.FindJobByID(ctx, jobs.ID(flags.Args()[0]))
	if err != nil {
		return classifyRepositoryError(err)
	}
	if job.Status != required {
		return exitError(
			ExitConflict,
			fmt.Errorf("job %s is %s, expected %s", job.ID, job.Status, required),
		)
	}
	if *background {
		record, launchErr := rt.launchBackground(ctx, job.ID)
		if launchErr != nil {
			return exitError(
				ExitTransfer,
				fmt.Errorf("start background job %s: %w", job.ID, launchErr),
			)
		}
		_, _ = fmt.Fprintf(
			stdout,
			"job %s running in background process %d\nattach with: s3flow attach %s\n",
			job.ID,
			record.PID,
			job.ID,
		)
		rt.logger.Info(
			"background transfer launched",
			"job_id", job.ID,
			"pid", record.PID,
		)
		return nil
	}
	return runScheduled(ctx, stdout, rt, job.ID)
}

func runCancelCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	rt *runtime,
) error {
	if len(args) != 1 {
		return usageError("usage: s3flow cancel <job-id>")
	}
	job, err := rt.store.FindJobByID(ctx, jobs.ID(args[0]))
	if err != nil {
		return classifyRepositoryError(err)
	}
	switch job.Status {
	case jobs.StatusCancelled:
		_, _ = fmt.Fprintf(stdout, "job %s cancelled\n", job.ID)
		return nil
	case jobs.StatusCompleted:
		return exitError(ExitConflict, errors.New("completed job cannot be cancelled"))
	case jobs.StatusCancelling:
	default:
		now := operationTime(time.Now().UTC(), job.UpdatedAt)
		if err := job.RequestCancel(now); err != nil {
			return exitError(ExitConflict, err)
		}
		job, err = rt.store.SaveJob(ctx, job, job.Revision)
		if err != nil {
			return classifyRepositoryError(err)
		}
	}
	_, _ = fmt.Fprintf(stdout, "cancellation requested for job %s\n", job.ID)
	rt.logger.Info("transfer cancellation requested", "job_id", job.ID)
	err = rt.scheduler.Run(ctx, job.ID)
	switch {
	case err == nil, errors.Is(err, scheduler.ErrCancelled):
		_, _ = fmt.Fprintf(stdout, "job %s cancelled\n", job.ID)
		return nil
	case errors.Is(err, jobs.ErrLeaseHeld):
		_, _ = fmt.Fprintf(stdout, "job %s will be cleaned up by its active worker\n", job.ID)
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return exitError(ExitInterrupted, err)
	default:
		return exitError(ExitTransfer, fmt.Errorf("cancel job %s: %w", job.ID, err))
	}
}

func runJobsReadCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	store *sqlite.Store,
) error {
	switch args[0] {
	case "list":
		return runJobsList(ctx, args[1:], stdout, store)
	case "show":
		return runJobsShow(ctx, args[1:], stdout, store)
	default:
		return usageError("usage: s3flow jobs <list|show|recover>")
	}
}

func runJobsList(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	store *sqlite.Store,
) error {
	flags := flag.NewFlagSet("jobs list", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	statusValue := flags.String("status", "", "filter by status")
	limit := flags.Int("limit", 0, "maximum jobs")
	jsonOutput := flags.Bool("json", false, "JSON output")
	if err := flags.Parse(args); err != nil || len(flags.Args()) != 0 {
		return usageError("usage: s3flow jobs list [--status STATUS] [--limit N] [--json]")
	}
	filter := jobs.ListFilter{Limit: *limit}
	if *limit < 0 {
		return usageError("job list limit cannot be negative")
	}
	if strings.TrimSpace(*statusValue) != "" {
		status := jobs.Status(strings.TrimSpace(*statusValue))
		if err := status.Validate(); err != nil {
			return usageError("%v", err)
		}
		filter.Statuses = []jobs.Status{status}
	}
	listed, err := store.ListJobs(ctx, filter)
	if err != nil {
		return classifyRepositoryError(err)
	}
	if *jsonOutput {
		return writeJSON(stdout, jobViews(listed))
	}
	writer := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(writer, "ID\tDIRECTION\tSTATUS\tPROGRESS\tUPDATED")
	for _, job := range listed {
		_, _ = fmt.Fprintf(
			writer,
			"%s\t%s\t%s\t%s\t%s\n",
			job.ID,
			job.Direction,
			job.Status,
			formatProgress(job),
			job.UpdatedAt.UTC().Format(time.RFC3339),
		)
	}
	return writer.Flush()
}

func runJobsShow(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	store *sqlite.Store,
) error {
	jsonOutput := false
	if len(args) == 2 && args[1] == "--json" {
		jsonOutput = true
		args = args[:1]
	}
	if len(args) != 1 {
		return usageError("usage: s3flow jobs show <job-id> [--json]")
	}
	job, err := store.FindJobByID(ctx, jobs.ID(args[0]))
	if err != nil {
		return classifyRepositoryError(err)
	}
	plan, err := store.FindTransferPlan(ctx, job.ID)
	if err != nil {
		return classifyRepositoryError(err)
	}
	parts, err := store.ListTransferParts(ctx, job.ID)
	if err != nil {
		return classifyRepositoryError(err)
	}
	if jsonOutput {
		return writeJSON(stdout, struct {
			Job   jobView             `json:"job"`
			Plan  jobs.TransferPlan   `json:"plan"`
			Parts []jobs.TransferPart `json:"parts"`
		}{
			Job:   newJobView(job),
			Plan:  plan,
			Parts: parts,
		})
	}
	_, _ = fmt.Fprintf(stdout, "id: %s\n", job.ID)
	_, _ = fmt.Fprintf(stdout, "direction: %s\n", job.Direction)
	_, _ = fmt.Fprintf(stdout, "status: %s\n", job.Status)
	_, _ = fmt.Fprintf(stdout, "source: %s\n", formatLocation(job.Source))
	_, _ = fmt.Fprintf(stdout, "destination: %s\n", formatLocation(job.Destination))
	_, _ = fmt.Fprintf(stdout, "progress: %s\n", formatProgress(job))
	_, _ = fmt.Fprintf(stdout, "parts: %d total, %d completed, %d failed\n",
		len(parts),
		job.Progress.CompletedParts,
		job.Progress.FailedParts,
	)
	if job.FailureReason != "" {
		_, _ = fmt.Fprintf(stdout, "failure: %s\n", job.FailureReason)
	}
	_, _ = fmt.Fprintf(stdout, "updated: %s\n", job.UpdatedAt.UTC().Format(time.RFC3339Nano))
	return nil
}

func runJobsRecoveryCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	rt *runtime,
) error {
	if len(args) == 0 || args[0] != "recover" {
		return usageError("usage: s3flow jobs <list|show|recover>")
	}
	flags := flag.NewFlagSet("jobs recover", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	limit := flags.Int("limit", 0, "maximum jobs")
	if err := flags.Parse(args[1:]); err != nil || len(flags.Args()) != 0 {
		return usageError("usage: s3flow jobs recover [--limit N]")
	}
	if *limit < 0 {
		return usageError("recovery limit cannot be negative")
	}
	if err := rt.scheduler.Recover(ctx, *limit); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return exitError(ExitInterrupted, err)
		}
		return exitError(ExitTransfer, err)
	}
	_, _ = fmt.Fprintln(stdout, "job recovery complete")
	return nil
}

func classifyRepositoryError(err error) error {
	switch {
	case errors.Is(err, jobs.ErrNotFound):
		return exitError(ExitNotFound, err)
	case errors.Is(err, jobs.ErrConflict),
		errors.Is(err, jobs.ErrLeaseHeld),
		errors.Is(err, jobs.ErrLeaseLost):
		return exitError(ExitConflict, err)
	default:
		return err
	}
}

type progressReporter struct {
	mu   sync.Mutex
	out  io.Writer
	last map[jobs.ID]string
}

func newProgressReporter(out io.Writer) *progressReporter {
	return &progressReporter{
		out:  out,
		last: make(map[jobs.ID]string),
	}
}

func (r *progressReporter) Report(job jobs.Job) {
	line := fmt.Sprintf(
		"job %s %s %s",
		job.ID,
		job.Status,
		formatProgress(job),
	)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.last[job.ID] == line {
		return
	}
	r.last[job.ID] = line
	_, _ = fmt.Fprintln(r.out, line)
}

type jobView struct {
	ID               jobs.ID        `json:"id"`
	Revision         int64          `json:"revision"`
	Direction        jobs.Direction `json:"direction"`
	Status           jobs.Status    `json:"status"`
	Source           string         `json:"source"`
	Destination      string         `json:"destination"`
	TotalBytes       int64          `json:"total_bytes"`
	TransferredBytes int64          `json:"transferred_bytes"`
	CompletedParts   int64          `json:"completed_parts"`
	FailedParts      int64          `json:"failed_parts"`
	FailureReason    string         `json:"failure_reason,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

func newJobView(job jobs.Job) jobView {
	return jobView{
		ID:               job.ID,
		Revision:         job.Revision,
		Direction:        job.Direction,
		Status:           job.Status,
		Source:           formatLocation(job.Source),
		Destination:      formatLocation(job.Destination),
		TotalBytes:       job.Progress.TotalBytes,
		TransferredBytes: job.Progress.TransferredBytes,
		CompletedParts:   job.Progress.CompletedParts,
		FailedParts:      job.Progress.FailedParts,
		FailureReason:    job.FailureReason,
		CreatedAt:        job.CreatedAt,
		UpdatedAt:        job.UpdatedAt,
	}
}

func jobViews(values []jobs.Job) []jobView {
	result := make([]jobView, 0, len(values))
	for _, job := range values {
		result = append(result, newJobView(job))
	}
	return result
}

func writeJSON(output io.Writer, value any) error {
	encoder := json.NewEncoder(output)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		return fmt.Errorf("encode JSON output: %w", err)
	}
	return nil
}

func formatProgress(job jobs.Job) string {
	percentage := int64(0)
	if job.Progress.TotalBytes > 0 {
		percentage = job.Progress.TransferredBytes * 100 / job.Progress.TotalBytes
	} else if job.Status == jobs.StatusCompleted {
		percentage = 100
	}
	return strconv.FormatInt(job.Progress.TransferredBytes, 10) + "/" +
		strconv.FormatInt(job.Progress.TotalBytes, 10) + " bytes (" +
		strconv.FormatInt(percentage, 10) + "%)"
}

func formatLocation(location jobs.Location) string {
	if location.Kind == jobs.LocationS3Object {
		return (s3uri.URI{Bucket: location.Bucket, Key: location.Key}).String()
	}
	return location.Path
}
