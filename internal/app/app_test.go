package app

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
)

func TestRunHelp(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := Run([]string{"help"}, &stdout, &stderr, build.Info{Version: "test"})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "adaptive S3 transfer client") {
		t.Fatalf("expected help output, got %q", stdout.String())
	}
}

func TestRunVersion(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := Run([]string{"version"}, &stdout, &stderr, build.Info{
		Version: "1.2.3",
		Commit:  "abc123",
		Date:    "2026-07-14",
	})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "s3flow 1.2.3") {
		t.Fatalf("expected version output, got %q", stdout.String())
	}
}

func TestRunDoctorInitializesStateDatabase(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	t.Setenv("S3FLOW_STATE_DIR", t.TempDir())

	err := Run([]string{"doctor"}, &stdout, &stderr, build.Info{Version: "test"})
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !strings.Contains(stdout.String(), "state db:") {
		t.Fatalf("expected state database output, got %q", stdout.String())
	}
}
