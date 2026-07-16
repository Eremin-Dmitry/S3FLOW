package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	AppName = "s3flow"

	envProfile   = "S3FLOW_PROFILE"
	envStateDir  = "S3FLOW_STATE_DIR"
	envLogLevel  = "S3FLOW_LOG_LEVEL"
	envAWSRegion = "AWS_REGION"
)

var profileNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// Config contains process-level configuration for s3flow.
// It must not contain long-lived secrets. AWS credentials are resolved by
// the AWS SDK credential chain in later milestones.
type Config struct {
	Profile   string
	StateDir  string
	LogLevel  string
	AWSRegion string
}

// LoadFromEnvironment reads config from environment variables and applies safe defaults.
func LoadFromEnvironment() (Config, error) {
	return Load(map[string]string{
		envProfile:   os.Getenv(envProfile),
		envStateDir:  os.Getenv(envStateDir),
		envLogLevel:  os.Getenv(envLogLevel),
		envAWSRegion: os.Getenv(envAWSRegion),
	})
}

// Load builds Config from the provided key/value source.
// This is intentionally test-friendly and does not read global process state.
func Load(values map[string]string) (Config, error) {
	stateDir, err := defaultStateDir(values[envStateDir])
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Profile:   withDefault(values[envProfile], "default"),
		StateDir:  stateDir,
		LogLevel:  normalizeLogLevel(withDefault(values[envLogLevel], "info")),
		AWSRegion: strings.TrimSpace(values[envAWSRegion]),
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// Validate checks whether the configuration is safe and internally consistent.
func (c Config) Validate() error {
	if strings.TrimSpace(c.Profile) == "" {
		return errors.New("profile cannot be empty")
	}
	if !profileNamePattern.MatchString(c.Profile) {
		return fmt.Errorf("profile %q contains unsupported characters", c.Profile)
	}
	if strings.TrimSpace(c.StateDir) == "" {
		return errors.New("state directory cannot be empty")
	}
	if !isSupportedLogLevel(c.LogLevel) {
		return fmt.Errorf("unsupported log level %q", c.LogLevel)
	}
	return nil
}

// EnsureStateDir creates the local state directory if it does not exist.
func (c Config) EnsureStateDir() error {
	return os.MkdirAll(c.StateDir, 0o700)
}

// StateDBPath returns the SQLite database path used for durable local state.
func (c Config) StateDBPath() string {
	return filepath.Join(c.StateDir, "s3flow.db")
}

func defaultStateDir(override string) (string, error) {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return filepath.Clean(trimmed), nil
	}

	configDir, err := os.UserConfigDir()
	if err == nil && strings.TrimSpace(configDir) != "" {
		return filepath.Join(configDir, AppName), nil
	}

	homeDir, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(homeDir) == "" {
		return "", errors.New("cannot determine user config directory; set S3FLOW_STATE_DIR")
	}
	return filepath.Join(homeDir, "."+AppName), nil
}

func withDefault(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}

func normalizeLogLevel(level string) string {
	return strings.ToLower(strings.TrimSpace(level))
}

func isSupportedLogLevel(level string) bool {
	switch normalizeLogLevel(level) {
	case "debug", "info", "warn", "error":
		return true
	default:
		return false
	}
}
