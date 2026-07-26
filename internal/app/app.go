package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/logging"
)

const usage = `s3flow - adaptive S3 transfer client

Usage:
  s3flow upload [--background] <local-path> <s3://bucket/key>
  s3flow download [--background] <s3://bucket/key> <local-path>
  s3flow jobs list [--status STATUS] [--limit N] [--json]
  s3flow jobs show <job-id> [--json]
  s3flow jobs recover [--limit N]
  s3flow sessions [--json]
  s3flow attach <job-id> [--json]
  s3flow tui [--interval DURATION] [--no-color] [--once]
  s3flow metrics serve [--listen ADDRESS]
  s3flow pause <job-id>
  s3flow resume [--background] <job-id>
  s3flow cancel <job-id>
  s3flow retry [--background] <job-id>
  s3flow doctor
  s3flow config show
  s3flow version
  s3flow help

Environment:
  S3FLOW_PROFILE        logical profile name, default: default
  S3FLOW_STATE_DIR      local state directory, default: OS config dir / s3flow
  S3FLOW_LOG_LEVEL      debug, info, warn, error; default: info
  AWS_REGION            AWS region
  S3FLOW_S3_ENDPOINT    custom S3-compatible base endpoint
  S3FLOW_S3_PATH_STYLE  use path-style S3 addressing; default: false
  S3FLOW_METRICS_LISTEN metrics server address; default: 127.0.0.1:9090
`

// Run executes the command-line application without signal cancellation.
func Run(args []string, stdout io.Writer, stderr io.Writer, info build.Info) error {
	return RunContext(context.Background(), args, stdout, stderr, info)
}

// RunContext executes the command-line application with cancellation.
func RunContext(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	info build.Info,
) error {
	return runContext(ctx, args, stdout, stderr, info, loadAWSBackend)
}

func runContext(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	info build.Info,
	loadBackend backendLoader,
) error {
	if ctx == nil {
		return errors.New("application context is nil")
	}
	if stdout == nil {
		return errors.New("stdout writer is nil")
	}
	if stderr == nil {
		return errors.New("stderr writer is nil")
	}
	if loadBackend == nil {
		return errors.New("backend loader is nil")
	}
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		_, _ = fmt.Fprint(stdout, usage)
		return nil
	}
	if args[0] == "version" || args[0] == "--version" || args[0] == "-v" {
		if len(args) != 1 {
			return usageError("usage: s3flow version")
		}
		_, _ = fmt.Fprintf(stdout, "s3flow %s commit=%s date=%s\n", info.Version, info.Commit, info.Date)
		return nil
	}

	cfg, err := config.LoadFromEnvironment()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := logging.New(stderr, cfg.LogLevel)

	switch args[0] {
	case "doctor":
		if len(args) != 1 {
			return usageError("usage: s3flow doctor")
		}
		doctorCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		store, err := openStore(doctorCtx, cfg)
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := store.Close(); closeErr != nil {
				logger.Warn("failed to close state database", "error", closeErr)
			}
		}()
		logger.Debug(
			"doctor check completed",
			"profile", cfg.Profile,
			"state_dir", cfg.StateDir,
			"state_db", cfg.StateDBPath(),
		)
		_, _ = fmt.Fprintln(stdout, "s3flow doctor: ok")
		_, _ = fmt.Fprintf(stdout, "profile: %s\n", cfg.Profile)
		_, _ = fmt.Fprintf(stdout, "state dir: %s\n", cfg.StateDir)
		_, _ = fmt.Fprintf(stdout, "state db: %s\n", cfg.StateDBPath())
		return nil
	case "config":
		return runConfigCommand(args[1:], stdout, cfg)
	case "upload", "download", "jobs", "sessions", "attach", "tui", "metrics",
		"pause", "resume", "cancel", "retry", "__worker":
		store, err := openStore(ctx, cfg)
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := store.Close(); closeErr != nil {
				logger.Warn("failed to close state database", "error", closeErr)
			}
		}()
		return runOperationalCommand(
			ctx,
			args,
			stdout,
			logger,
			cfg,
			store,
			loadBackend,
			info,
		)
	default:
		return usageError(
			"unknown command %q\n\n%s",
			args[0],
			strings.TrimSpace(usage),
		)
	}
}

func runConfigCommand(args []string, stdout io.Writer, cfg config.Config) error {
	if len(args) != 1 || args[0] != "show" {
		return usageError("usage: s3flow config show")
	}

	view := map[string]string{
		"profile":        cfg.Profile,
		"state_dir":      cfg.StateDir,
		"state_db":       cfg.StateDBPath(),
		"log_level":      cfg.LogLevel,
		"aws_region":     cfg.AWSRegion,
		"s3_endpoint":    cfg.S3Endpoint,
		"s3_path_style":  fmt.Sprintf("%t", cfg.S3PathStyle),
		"metrics_listen": cfg.MetricsListen,
	}
	encoded, err := json.MarshalIndent(view, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	_, _ = fmt.Fprintln(stdout, string(encoded))
	return nil
}
