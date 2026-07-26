package tui

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

type fakeBackend struct {
	entries []Entry
	action  Action
	jobID   jobs.ID
	err     error
}

func (b *fakeBackend) Snapshot(context.Context) ([]Entry, error) {
	return append([]Entry(nil), b.entries...), b.err
}

func (b *fakeBackend) Apply(_ context.Context, action Action, jobID jobs.ID) error {
	b.action = action
	b.jobID = jobID
	return b.err
}

func TestRenderShowsJobsSelectionAndControls(t *testing.T) {
	running := tuiTestJob(t, "job_abcdefghijklmnopqrstuvwxyz", jobs.StatusRunning, 100, 45)
	completed := tuiTestJob(t, "job_completed", jobs.StatusCompleted, 10, 10)
	output := Render(Model{
		Entries: []Entry{
			{
				Job:          running,
				SessionState: "running",
				SessionPID:   42,
				Concurrency:  3,
				Source:       "/tmp/source.bin",
				Destination:  "s3://bucket/object.bin",
			},
			{
				Job:         completed,
				Source:      "s3://bucket/complete.bin",
				Destination: "/tmp/complete.bin",
			},
		},
		Selected: 0,
		Width:    100,
		Height:   16,
		Color:    false,
		Message:  "ready",
	})
	for _, expected := range []string{
		"s3flow transfers",
		"job_abcd…rstuvwxyz",
		"[█████░░░░░░░]  45%",
		"running:42",
		"adaptive concurrency: 3 (durable bounds 1..16)",
		"source: /tmp/source.bin",
		"p pause",
		"ready",
	} {
		if !strings.Contains(output, expected) {
			t.Fatalf("rendered dashboard does not contain %q:\n%s", expected, output)
		}
	}
}

func TestRunOnceDoesNotRequireTerminal(t *testing.T) {
	job := tuiTestJob(t, "job_once", jobs.StatusPaused, 10, 5)
	backend := &fakeBackend{entries: []Entry{{Job: job, Source: "a", Destination: "b"}}}
	var output bytes.Buffer
	options := DefaultOptions()
	options.Once = true
	options.Color = false
	if err := Run(context.Background(), os.Stdin, &output, backend, options); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(output.String(), "job_once") ||
		!strings.Contains(output.String(), "paused") {
		t.Fatalf("unexpected one-shot dashboard:\n%s", output.String())
	}
}

func TestActionsRespectJobState(t *testing.T) {
	cases := []struct {
		key    byte
		status jobs.Status
		want   Action
	}{
		{key: 'p', status: jobs.StatusRunning, want: ActionPause},
		{key: 'r', status: jobs.StatusPaused, want: ActionResume},
		{key: 'r', status: jobs.StatusFailed, want: ActionRetry},
		{key: 'c', status: jobs.StatusRunning, want: ActionCancel},
	}
	for _, test := range cases {
		actual, err := actionForKey(test.key, test.status)
		if err != nil || actual != test.want {
			t.Fatalf(
				"actionForKey(%q, %s) = %q, %v; want %q",
				test.key,
				test.status,
				actual,
				err,
				test.want,
			)
		}
	}
	if _, err := actionForKey('p', jobs.StatusCompleted); err == nil {
		t.Fatal("completed job unexpectedly allowed pause")
	}
	if _, err := actionForKey('c', jobs.StatusCancelled); err == nil {
		t.Fatal("cancelled job unexpectedly allowed cancel")
	}
}

func TestPreserveSelectionTracksJobAcrossReordering(t *testing.T) {
	first := Entry{Job: tuiTestJob(t, "job_first", jobs.StatusPending, 0, 0)}
	second := Entry{Job: tuiTestJob(t, "job_second", jobs.StatusPending, 0, 0)}
	if selected := preserveSelection(0, second.Job.ID, []Entry{second, first}); selected != 0 {
		t.Fatalf("selected index = %d, want 0", selected)
	}
	model := Model{Entries: []Entry{first, second}, Selected: 0}
	moveSelection(&model, -1)
	if model.Selected != 1 || model.SelectedJobID != second.Job.ID {
		t.Fatalf("selection did not wrap: %+v", model)
	}
}

func TestRunValidatesOptions(t *testing.T) {
	backend := &fakeBackend{}
	var output bytes.Buffer
	err := Run(
		context.Background(),
		os.Stdin,
		&output,
		backend,
		Options{Once: true, Interval: time.Millisecond, Width: 100, Height: 30},
	)
	if err == nil {
		t.Fatal("Run unexpectedly accepted an unsafe refresh interval")
	}
	backend.err = errors.New("snapshot failed")
	options := DefaultOptions()
	options.Once = true
	if err := Run(context.Background(), os.Stdin, &output, backend, options); err == nil {
		t.Fatal("Run unexpectedly ignored snapshot failure")
	}
}

func tuiTestJob(
	t *testing.T,
	id jobs.ID,
	status jobs.Status,
	total int64,
	transferred int64,
) jobs.Job {
	t.Helper()
	now := time.Now().UTC().Add(-time.Minute)
	job, err := jobs.NewTransferJob(
		id,
		jobs.DirectionUpload,
		jobs.LocalPath("/tmp/source"),
		jobs.S3Object("test-bucket", "object"),
		now,
	)
	if err != nil {
		t.Fatalf("NewTransferJob returned error: %v", err)
	}
	job.Status = status
	job.Progress = jobs.Progress{
		TotalBytes:       total,
		TransferredBytes: transferred,
	}
	return job
}
