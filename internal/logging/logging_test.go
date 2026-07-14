package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestLoggerRedactsSensitiveAttributes(t *testing.T) {
	var output bytes.Buffer
	logger := New(&output, "debug")

	logger.Info("credentials loaded",
		slog.String("aws_access_key_id", "AKIA_TEST"),
		slog.String("safe_field", "visible"),
	)

	line := output.String()
	if strings.Contains(line, "AKIA_TEST") {
		t.Fatalf("expected access key to be redacted, got log line: %s", line)
	}
	if !strings.Contains(line, "[REDACTED]") {
		t.Fatalf("expected redaction marker, got log line: %s", line)
	}
	if !strings.Contains(line, "visible") {
		t.Fatalf("expected non-sensitive field to remain visible, got log line: %s", line)
	}
}
