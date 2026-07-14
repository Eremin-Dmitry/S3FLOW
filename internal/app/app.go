package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/logging"
)

const usage = `s3flow - adaptive S3 transfer client

Usage:
  s3flow help
  s3flow version
  s3flow doctor
  s3flow config show

Environment:
  S3FLOW_PROFILE     logical profile name, default: default
  S3FLOW_STATE_DIR   local state directory, default: OS config dir / s3flow
  S3FLOW_LOG_LEVEL   debug, info, warn, error; default: info
  AWS_REGION         AWS region used by future S3 operations
`

// Run executes the command-line application.
func Run(args []string, stdout io.Writer, stderr io.Writer, info build.Info) error {
	if stdout == nil {
		return errors.New("stdout writer is nil")
	}
	if stderr == nil {
		return errors.New("stderr writer is nil")
	}

	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		_, _ = fmt.Fprint(stdout, usage)
		return nil
	}

	cfg, err := config.LoadFromEnvironment()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := logging.New(stderr, cfg.LogLevel)

	switch args[0] {
	case "version", "--version", "-v":
		_, _ = fmt.Fprintf(stdout, "s3flow %s commit=%s date=%s\n", info.Version, info.Commit, info.Date)
		return nil
	case "doctor":
		if err := cfg.EnsureStateDir(); err != nil {
			return fmt.Errorf("prepare state directory: %w", err)
		}
		logger.Debug("doctor check completed", "profile", cfg.Profile, "state_dir", cfg.StateDir)
		_, _ = fmt.Fprintln(stdout, "s3flow doctor: ok")
		_, _ = fmt.Fprintf(stdout, "profile: %s\n", cfg.Profile)
		_, _ = fmt.Fprintf(stdout, "state dir: %s\n", cfg.StateDir)
		return nil
	case "config":
		return runConfigCommand(args[1:], stdout, cfg)
	default:
		return fmt.Errorf("unknown command %q\n\n%s", args[0], strings.TrimSpace(usage))
	}
}

func runConfigCommand(args []string, stdout io.Writer, cfg config.Config) error {
	if len(args) != 1 || args[0] != "show" {
		return errors.New("usage: s3flow config show")
	}

	view := map[string]string{
		"profile":    cfg.Profile,
		"state_dir":  cfg.StateDir,
		"log_level":  cfg.LogLevel,
		"aws_region": cfg.AWSRegion,
	}
	encoded, err := json.MarshalIndent(view, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	_, _ = fmt.Fprintln(stdout, string(encoded))
	return nil
}
