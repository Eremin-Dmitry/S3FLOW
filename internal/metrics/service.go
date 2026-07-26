package metrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
)

type JobSource interface {
	ListJobs(context.Context, jobs.ListFilter) ([]jobs.Job, error)
}

type SessionSource interface {
	List(context.Context) ([]session.Record, error)
}

type Service struct {
	jobs     JobSource
	sessions SessionSource
	info     build.Info
	logger   *slog.Logger
}

func New(
	jobSource JobSource,
	sessionSource SessionSource,
	info build.Info,
	logger *slog.Logger,
) (*Service, error) {
	if jobSource == nil {
		return nil, errors.New("metrics job source is nil")
	}
	if sessionSource == nil {
		return nil, errors.New("metrics session source is nil")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		jobs:     jobSource,
		sessions: sessionSource,
		info:     info,
		logger:   logger,
	}, nil
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.serveHealth)
	mux.HandleFunc("/metrics", s.serveMetrics)
	return securityHeaders(mux)
}

func (s *Service) Serve(
	ctx context.Context,
	address string,
	onReady func(net.Addr),
) error {
	if ctx == nil {
		return errors.New("metrics server context is nil")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen for metrics: %w", err)
	}
	defer listener.Close()
	if onReady != nil {
		onReady(listener.Addr())
	}
	server := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	shutdownDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_ = server.Shutdown(shutdownCtx)
			cancel()
		case <-shutdownDone:
		}
	}()
	err = server.Serve(listener)
	close(shutdownDone)
	if errors.Is(err, http.ErrServerClosed) && ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("serve metrics: %w", err)
	}
	return nil
}

func (s *Service) serveHealth(response http.ResponseWriter, request *http.Request) {
	if !allowRead(response, request) {
		return
	}
	if _, _, err := s.snapshot(request.Context()); err != nil {
		s.logger.Warn("metrics health check failed", "error", err)
		http.Error(response, `{"status":"unavailable"}`, http.StatusServiceUnavailable)
		return
	}
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(http.StatusOK)
	if request.Method != http.MethodHead {
		_, _ = io.WriteString(response, `{"status":"ok"}`+"\n")
	}
}

func (s *Service) serveMetrics(response http.ResponseWriter, request *http.Request) {
	if !allowRead(response, request) {
		return
	}
	listedJobs, sessions, err := s.snapshot(request.Context())
	if err != nil {
		s.logger.Warn("metrics scrape failed", "error", err)
		http.Error(response, "metrics unavailable", http.StatusInternalServerError)
		return
	}
	response.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	response.WriteHeader(http.StatusOK)
	if request.Method == http.MethodHead {
		return
	}
	if err := Render(response, s.info, listedJobs, sessions); err != nil {
		s.logger.Warn("metrics response write failed", "error", err)
	}
}

func (s *Service) snapshot(ctx context.Context) ([]jobs.Job, []session.Record, error) {
	listedJobs, err := s.jobs.ListJobs(ctx, jobs.ListFilter{})
	if err != nil {
		return nil, nil, fmt.Errorf("list jobs: %w", err)
	}
	sessions, err := s.sessions.List(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list sessions: %w", err)
	}
	return listedJobs, sessions, nil
}

func Render(
	output io.Writer,
	info build.Info,
	listedJobs []jobs.Job,
	records []session.Record,
) error {
	if output == nil {
		return errors.New("metrics output is nil")
	}
	jobsCopy := append([]jobs.Job(nil), listedJobs...)
	sort.Slice(jobsCopy, func(i int, j int) bool {
		return jobsCopy[i].ID < jobsCopy[j].ID
	})
	recordsCopy := append([]session.Record(nil), records...)
	sort.Slice(recordsCopy, func(i int, j int) bool {
		return recordsCopy[i].JobID < recordsCopy[j].JobID
	})

	var metrics strings.Builder
	metrics.WriteString("# HELP s3flow_up Whether the metrics process can read local state.\n")
	metrics.WriteString("# TYPE s3flow_up gauge\n")
	metrics.WriteString("s3flow_up 1\n")
	metrics.WriteString("# HELP s3flow_build_info Build metadata for the running s3flow binary.\n")
	metrics.WriteString("# TYPE s3flow_build_info gauge\n")
	writeMetric(
		&metrics,
		"s3flow_build_info",
		map[string]string{"version": info.Version, "commit": info.Commit},
		1,
	)

	writeJobMetrics(&metrics, jobsCopy)
	writeSessionMetrics(&metrics, recordsCopy)
	_, err := io.WriteString(output, metrics.String())
	return err
}

func writeJobMetrics(output *strings.Builder, listed []jobs.Job) {
	output.WriteString("# HELP s3flow_jobs Number of durable transfer jobs by direction and status.\n")
	output.WriteString("# TYPE s3flow_jobs gauge\n")
	counts := make(map[string]int)
	for _, job := range listed {
		counts[string(job.Direction)+"\x00"+string(job.Status)]++
	}
	for _, direction := range []jobs.Direction{jobs.DirectionUpload, jobs.DirectionDownload} {
		for _, status := range allStatuses {
			writeMetric(
				output,
				"s3flow_jobs",
				map[string]string{"direction": string(direction), "status": string(status)},
				float64(counts[string(direction)+"\x00"+string(status)]),
			)
		}
	}

	writeHelpAndType(output, "s3flow_job_info", "Identity and current state of a durable transfer job.", "gauge")
	writeHelpAndType(output, "s3flow_job_total_bytes", "Planned bytes for a durable transfer job.", "gauge")
	writeHelpAndType(output, "s3flow_job_transferred_bytes", "Durably transferred bytes for a job.", "gauge")
	writeHelpAndType(output, "s3flow_job_progress_ratio", "Durable job progress from zero to one.", "gauge")
	writeHelpAndType(output, "s3flow_job_completed_parts", "Durably completed transfer parts.", "gauge")
	writeHelpAndType(output, "s3flow_job_failed_parts", "Currently failed transfer parts.", "gauge")
	writeHelpAndType(output, "s3flow_job_updated_timestamp_seconds", "Unix timestamp of the last durable job update.", "gauge")
	for _, job := range listed {
		labels := map[string]string{
			"job_id":    string(job.ID),
			"direction": string(job.Direction),
			"status":    string(job.Status),
		}
		ratio := float64(0)
		if job.Progress.TotalBytes > 0 {
			ratio = float64(job.Progress.TransferredBytes) / float64(job.Progress.TotalBytes)
		} else if job.Status == jobs.StatusCompleted {
			ratio = 1
		}
		writeMetric(output, "s3flow_job_info", labels, 1)
		writeMetric(output, "s3flow_job_total_bytes", labels, float64(job.Progress.TotalBytes))
		writeMetric(output, "s3flow_job_transferred_bytes", labels, float64(job.Progress.TransferredBytes))
		writeMetric(output, "s3flow_job_progress_ratio", labels, ratio)
		writeMetric(output, "s3flow_job_completed_parts", labels, float64(job.Progress.CompletedParts))
		writeMetric(output, "s3flow_job_failed_parts", labels, float64(job.Progress.FailedParts))
		writeMetric(output, "s3flow_job_updated_timestamp_seconds", labels, float64(job.UpdatedAt.Unix()))
	}
}

func writeSessionMetrics(output *strings.Builder, records []session.Record) {
	output.WriteString("# HELP s3flow_sessions Number of local worker sessions by state.\n")
	output.WriteString("# TYPE s3flow_sessions gauge\n")
	counts := make(map[session.State]int)
	for _, record := range records {
		counts[record.State]++
	}
	for _, state := range []session.State{session.StateStarting, session.StateRunning, session.StateStopped} {
		writeMetric(
			output,
			"s3flow_sessions",
			map[string]string{"state": string(state)},
			float64(counts[state]),
		)
	}

	writeHelpAndType(output, "s3flow_session_info", "Identity and state of a local worker session.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_concurrency", "Current adaptive transfer concurrency.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_concurrency_min", "Minimum adaptive concurrency bound.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_concurrency_max", "Maximum adaptive concurrency bound.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_ewma_bytes_per_second", "Exponentially weighted transfer throughput.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_ewma_latency_seconds", "Exponentially weighted part latency.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_successful_parts", "Successful parts observed by adaptive control.", "gauge")
	writeHelpAndType(output, "s3flow_transfer_failed_attempts", "Failed attempts observed by adaptive control.", "gauge")
	for _, record := range records {
		labels := map[string]string{
			"job_id":     string(record.JobID),
			"state":      string(record.State),
			"job_status": string(record.JobStatus),
		}
		writeMetric(output, "s3flow_session_info", labels, 1)
		if record.Adaptive == nil {
			continue
		}
		transferLabels := map[string]string{"job_id": string(record.JobID)}
		writeMetric(output, "s3flow_transfer_concurrency", transferLabels, float64(record.Adaptive.Current))
		writeMetric(output, "s3flow_transfer_concurrency_min", transferLabels, float64(record.Adaptive.Min))
		writeMetric(output, "s3flow_transfer_concurrency_max", transferLabels, float64(record.Adaptive.Max))
		writeMetric(output, "s3flow_transfer_ewma_bytes_per_second", transferLabels, record.Adaptive.EWMABytesPerSecond)
		writeMetric(output, "s3flow_transfer_ewma_latency_seconds", transferLabels, record.Adaptive.EWMALatency.Seconds())
		writeMetric(output, "s3flow_transfer_successful_parts", transferLabels, float64(record.Adaptive.SuccessfulTasks))
		writeMetric(output, "s3flow_transfer_failed_attempts", transferLabels, float64(record.Adaptive.FailedAttempts))
	}
}

func writeHelpAndType(output *strings.Builder, name string, help string, metricType string) {
	output.WriteString("# HELP ")
	output.WriteString(name)
	output.WriteByte(' ')
	output.WriteString(help)
	output.WriteByte('\n')
	output.WriteString("# TYPE ")
	output.WriteString(name)
	output.WriteByte(' ')
	output.WriteString(metricType)
	output.WriteByte('\n')
}

func writeMetric(
	output *strings.Builder,
	name string,
	labels map[string]string,
	value float64,
) {
	output.WriteString(name)
	if len(labels) > 0 {
		keys := make([]string, 0, len(labels))
		for key := range labels {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		output.WriteByte('{')
		for index, key := range keys {
			if index > 0 {
				output.WriteByte(',')
			}
			output.WriteString(key)
			output.WriteString(`="`)
			output.WriteString(escapeLabel(labels[key]))
			output.WriteByte('"')
		}
		output.WriteByte('}')
	}
	output.WriteByte(' ')
	output.WriteString(strconv.FormatFloat(value, 'g', -1, 64))
	output.WriteByte('\n')
}

func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func allowRead(response http.ResponseWriter, request *http.Request) bool {
	if request.Method == http.MethodGet || request.Method == http.MethodHead {
		return true
	}
	response.Header().Set("Allow", "GET, HEAD")
	http.Error(response, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		response.Header().Set("Cache-Control", "no-store")
		response.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(response, request)
	})
}

var allStatuses = []jobs.Status{
	jobs.StatusPending,
	jobs.StatusRunning,
	jobs.StatusPaused,
	jobs.StatusCompleted,
	jobs.StatusFailed,
	jobs.StatusCancelling,
	jobs.StatusCancelled,
	jobs.StatusRecovering,
}
