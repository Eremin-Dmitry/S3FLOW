package session

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
)

func TestSessionSocketStreamsLatestSnapshotThroughCompletion(t *testing.T) {
	path := shortSocketPath(t)
	server, err := Listen(path, os.Getpid())
	if err != nil {
		t.Fatalf("Listen returned error: %v", err)
	}
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- server.Serve(ctx)
	}()

	now := time.Now().UTC().Add(-time.Minute)
	job := sessionTestJob(t, "job_socket_stream", now)
	if err := job.Start(now.Add(time.Second)); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	server.Publish(job)

	snapshots := make(chan Snapshot, 2)
	watchResult := make(chan error, 1)
	go func() {
		watchResult <- Watch(context.Background(), path, func(snapshot Snapshot) error {
			snapshots <- snapshot
			return nil
		})
	}()
	first := awaitSnapshot(t, snapshots)
	if first.Job.Status != jobs.StatusRunning || first.PID != os.Getpid() {
		t.Fatalf("unexpected initial snapshot: %+v", first)
	}

	job.Progress = jobs.Progress{TotalBytes: 0, TransferredBytes: 0, CompletedParts: 1}
	if err := job.Complete(now.Add(2 * time.Second)); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}
	server.Publish(job)
	second := awaitSnapshot(t, snapshots)
	if second.Job.Status != jobs.StatusCompleted {
		t.Fatalf("unexpected final snapshot: %+v", second)
	}
	if err := <-watchResult; err != nil {
		t.Fatalf("Watch returned error: %v", err)
	}

	cancel()
	if err := <-serveResult; err != nil {
		t.Fatalf("Serve returned error: %v", err)
	}
}

func TestListenRefusesToReplaceRegularFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.sock")
	if err := os.WriteFile(path, []byte("not a socket"), 0o600); err != nil {
		t.Fatalf("write regular file: %v", err)
	}
	if _, err := Listen(path, os.Getpid()); err == nil {
		t.Fatal("Listen unexpectedly replaced a regular file")
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read preserved file: %v", err)
	}
	if string(content) != "not a socket" {
		t.Fatalf("regular file changed: %q", content)
	}
}

func TestWatchHonorsCancellation(t *testing.T) {
	path := shortSocketPath(t)
	server, err := Listen(path, os.Getpid())
	if err != nil {
		t.Fatalf("Listen returned error: %v", err)
	}
	defer server.Close()
	ctx, cancelServer := context.WithCancel(context.Background())
	defer cancelServer()
	go server.Serve(ctx)

	watchCtx, cancelWatch := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- Watch(watchCtx, path, func(Snapshot) error { return nil })
	}()
	cancelWatch()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Watch error = %v, want context.Canceled", err)
	}
}

func awaitSnapshot(t *testing.T, snapshots <-chan Snapshot) Snapshot {
	t.Helper()
	select {
	case snapshot := <-snapshots:
		return snapshot
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for session snapshot")
		return Snapshot{}
	}
}

func shortSocketPath(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "s3flow-session-")
	if err != nil {
		t.Fatalf("create short socket directory: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(directory); err != nil {
			t.Errorf("remove short socket directory: %v", err)
		}
	})
	return filepath.Join(directory, "session.sock")
}
