package metrics

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/transfer/adaptive"
)

type fakeJobSource struct {
	jobs []jobs.Job
	err  error
}

func (source fakeJobSource) ListJobs(context.Context, jobs.ListFilter) ([]jobs.Job, error) {
	return source.jobs, source.err
}

type fakeSessionSource struct {
	records []session.Record
	err     error
}

func (source fakeSessionSource) List(context.Context) ([]session.Record, error) {
	return source.records, source.err
}

func TestHandlerExportsDurableAndAdaptiveMetricsWithoutLocations(t *testing.T) {
	now := time.Date(2026, 7, 26, 12, 0, 0, 0, time.UTC)
	job, err := jobs.NewTransferJob(
		"job_metrics",
		jobs.DirectionUpload,
		jobs.LocalPath("/secret/source"),
		jobs.S3Object("secret-bucket", "secret-key"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Revision = 1
	job.Status = jobs.StatusRunning
	job.Progress = jobs.Progress{
		TotalBytes:       100,
		TransferredBytes: 50,
		CompletedParts:   2,
		FailedParts:      1,
	}
	telemetry := adaptive.Snapshot{
		TransferID:         string(job.ID),
		Current:            3,
		Min:                1,
		Max:                8,
		SuccessfulTasks:    2,
		FailedAttempts:     1,
		TransferredBytes:   50,
		EWMALatency:        2 * time.Second,
		EWMABytesPerSecond: 25,
	}
	service, err := New(
		fakeJobSource{jobs: []jobs.Job{job}},
		fakeSessionSource{records: []session.Record{{
			Version:    1,
			JobID:      job.ID,
			PID:        42,
			State:      session.StateRunning,
			SocketPath: "/tmp/session.sock",
			LogPath:    "/tmp/session.log",
			JobStatus:  job.Status,
			Progress:   job.Progress,
			StartedAt:  now,
			UpdatedAt:  now,
			Adaptive:   &telemetry,
		}}},
		build.Info{Version: `1.0"test`, Commit: "abc123"},
		nil,
	)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	service.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200: %s", response.Code, response.Body.String())
	}
	body := response.Body.String()
	for _, expected := range []string{
		`s3flow_build_info{commit="abc123",version="1.0\"test"} 1`,
		`s3flow_jobs{direction="upload",status="running"} 1`,
		`s3flow_job_progress_ratio{direction="upload",job_id="job_metrics",status="running"} 0.5`,
		`s3flow_transfer_concurrency{job_id="job_metrics"} 3`,
		`s3flow_transfer_ewma_latency_seconds{job_id="job_metrics"} 2`,
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("metrics output does not contain %q:\n%s", expected, body)
		}
	}
	if strings.Contains(body, "secret") {
		t.Fatalf("metrics leaked a transfer location:\n%s", body)
	}
	if got := response.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
}

func TestHealthAndMetricsReportSourceFailures(t *testing.T) {
	expected := errors.New("database unavailable")
	service, err := New(
		fakeJobSource{err: expected},
		fakeSessionSource{},
		build.Info{},
		nil,
	)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	for _, path := range []string{"/healthz", "/metrics"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		response := httptest.NewRecorder()
		service.Handler().ServeHTTP(response, request)
		if response.Code < 500 {
			t.Fatalf("%s status = %d, want server error", path, response.Code)
		}
		if strings.Contains(response.Body.String(), expected.Error()) {
			t.Fatalf("%s leaked an internal error: %s", path, response.Body.String())
		}
	}
}

func TestHandlerAllowsOnlyReadMethods(t *testing.T) {
	service, err := New(fakeJobSource{}, fakeSessionSource{}, build.Info{}, nil)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/metrics", bytes.NewReader(nil))
	response := httptest.NewRecorder()
	service.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", response.Code)
	}
}
