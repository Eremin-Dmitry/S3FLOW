package logging

import (
	"io"
	"log/slog"
	"strings"
)

// New creates a structured logger with conservative secret redaction.
func New(output io.Writer, level string) *slog.Logger {
	var slogLevel slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}

	handler := slog.NewJSONHandler(output, &slog.HandlerOptions{
		Level: slogLevel,
		ReplaceAttr: func(groups []string, attr slog.Attr) slog.Attr {
			if shouldRedact(attr.Key) {
				return slog.String(attr.Key, "[REDACTED]")
			}
			return attr
		},
	})

	return slog.New(handler)
}

func shouldRedact(key string) bool {
	normalized := strings.ToLower(key)
	secretMarkers := []string{
		"access_key",
		"secret",
		"token",
		"password",
		"credential",
		"authorization",
		"session",
	}
	for _, marker := range secretMarkers {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	return false
}
