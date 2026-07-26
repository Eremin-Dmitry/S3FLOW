package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const (
	AppName = "s3flow"

	envProfile       = "S3FLOW_PROFILE"
	envStateDir      = "S3FLOW_STATE_DIR"
	envLogLevel      = "S3FLOW_LOG_LEVEL"
	envAWSRegion     = "AWS_REGION"
	envS3Endpoint    = "S3FLOW_S3_ENDPOINT"
	envS3PathStyle   = "S3FLOW_S3_PATH_STYLE"
	envMetricsListen = "S3FLOW_METRICS_LISTEN"
)

var profileNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// Config contains process-level configuration for s3flow.
// It must not contain long-lived secrets. AWS credentials are resolved by
// the AWS SDK credential chain in later milestones.
type Config struct {
	Profile       string
	StateDir      string
	LogLevel      string
	AWSRegion     string
	S3Endpoint    string
	S3PathStyle   bool
	MetricsListen string
}

// LoadFromEnvironment reads config from environment variables and applies safe defaults.
func LoadFromEnvironment() (Config, error) {
	return Load(map[string]string{
		envProfile:       os.Getenv(envProfile),
		envStateDir:      os.Getenv(envStateDir),
		envLogLevel:      os.Getenv(envLogLevel),
		envAWSRegion:     os.Getenv(envAWSRegion),
		envS3Endpoint:    os.Getenv(envS3Endpoint),
		envS3PathStyle:   os.Getenv(envS3PathStyle),
		envMetricsListen: os.Getenv(envMetricsListen),
	})
}

// Load builds Config from the provided key/value source.
// This is intentionally test-friendly and does not read global process state.
func Load(values map[string]string) (Config, error) {
	stateDir, err := defaultStateDir(values[envStateDir])
	if err != nil {
		return Config{}, err
	}
	s3PathStyle, err := parseOptionalBool(envS3PathStyle, values[envS3PathStyle])
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Profile:       withDefault(values[envProfile], "default"),
		StateDir:      stateDir,
		LogLevel:      normalizeLogLevel(withDefault(values[envLogLevel], "info")),
		AWSRegion:     strings.TrimSpace(values[envAWSRegion]),
		S3Endpoint:    strings.TrimSpace(values[envS3Endpoint]),
		S3PathStyle:   s3PathStyle,
		MetricsListen: withDefault(values[envMetricsListen], "127.0.0.1:9090"),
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
	if err := validateS3Endpoint(c.S3Endpoint); err != nil {
		return err
	}
	if err := validateListenAddress(c.MetricsListen); err != nil {
		return err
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

func parseOptionalBool(name string, value string) (bool, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return false, nil
	}
	parsed, err := strconv.ParseBool(trimmed)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", name, err)
	}
	return parsed, nil
}

func validateS3Endpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}
	parsed, err := url.ParseRequestURI(endpoint)
	if err != nil {
		return fmt.Errorf("parse S3 endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("S3 endpoint must use http or https")
	}
	if parsed.Host == "" {
		return errors.New("S3 endpoint must include a host")
	}
	if parsed.User != nil {
		return errors.New("S3 endpoint must not include user info")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("S3 endpoint must not include a query or fragment")
	}
	return nil
}

func validateListenAddress(address string) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil {
		return fmt.Errorf("parse metrics listen address: %w", err)
	}
	if strings.ContainsAny(host, "/?#") {
		return errors.New("metrics listen address contains unsupported characters")
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 0 || number > 65535 {
		return errors.New("metrics listen port must be between 0 and 65535")
	}
	return nil
}
