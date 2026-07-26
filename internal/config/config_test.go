package config

import "testing"

func TestLoadAppliesDefaults(t *testing.T) {
	cfg, err := Load(map[string]string{
		"S3FLOW_STATE_DIR": t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Profile != "default" {
		t.Fatalf("expected default profile, got %q", cfg.Profile)
	}
	if cfg.LogLevel != "info" {
		t.Fatalf("expected default log level info, got %q", cfg.LogLevel)
	}
	if cfg.StateDir == "" {
		t.Fatal("expected state directory to be set")
	}
	if cfg.S3PathStyle {
		t.Fatal("expected path-style addressing to default to false")
	}
	if cfg.MetricsListen != "127.0.0.1:9090" {
		t.Fatalf("unexpected default metrics address %q", cfg.MetricsListen)
	}
}

func TestLoadRejectsUnsafeProfileName(t *testing.T) {
	_, err := Load(map[string]string{
		"S3FLOW_PROFILE":   "../../secret",
		"S3FLOW_STATE_DIR": t.TempDir(),
	})
	if err == nil {
		t.Fatal("expected unsafe profile name to be rejected")
	}
}

func TestLoadRejectsUnsupportedLogLevel(t *testing.T) {
	_, err := Load(map[string]string{
		"S3FLOW_LOG_LEVEL": "trace",
		"S3FLOW_STATE_DIR": t.TempDir(),
	})
	if err == nil {
		t.Fatal("expected unsupported log level to be rejected")
	}
}

func TestEnsureStateDirCreatesPrivateDirectory(t *testing.T) {
	stateDir := t.TempDir() + "/nested/state"
	cfg, err := Load(map[string]string{
		"S3FLOW_STATE_DIR": stateDir,
	})
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if err := cfg.EnsureStateDir(); err != nil {
		t.Fatalf("EnsureStateDir returned error: %v", err)
	}
}

func TestStateDBPathUsesStateDirectory(t *testing.T) {
	cfg, err := Load(map[string]string{
		"S3FLOW_STATE_DIR": t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if got := cfg.StateDBPath(); got == cfg.StateDir || got == "" {
		t.Fatalf("expected database path inside state dir, got %q", got)
	}
}

func TestLoadParsesS3ClientOptions(t *testing.T) {
	cfg, err := Load(map[string]string{
		"S3FLOW_STATE_DIR":     t.TempDir(),
		"S3FLOW_S3_ENDPOINT":   "http://127.0.0.1:9000",
		"S3FLOW_S3_PATH_STYLE": "true",
	})
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.S3Endpoint != "http://127.0.0.1:9000" || !cfg.S3PathStyle {
		t.Fatalf("unexpected S3 client config: %+v", cfg)
	}
}

func TestLoadRejectsInvalidS3PathStyle(t *testing.T) {
	_, err := Load(map[string]string{
		"S3FLOW_STATE_DIR":     t.TempDir(),
		"S3FLOW_S3_PATH_STYLE": "sometimes",
	})
	if err == nil {
		t.Fatal("expected invalid path-style boolean to be rejected")
	}
}

func TestLoadRejectsUnsafeS3Endpoint(t *testing.T) {
	_, err := Load(map[string]string{
		"S3FLOW_STATE_DIR":   t.TempDir(),
		"S3FLOW_S3_ENDPOINT": "https://user:secret@example.com?token=secret",
	})
	if err == nil {
		t.Fatal("expected endpoint credentials and query to be rejected")
	}
}

func TestLoadParsesMetricsListenAddress(t *testing.T) {
	cfg, err := Load(map[string]string{
		"S3FLOW_STATE_DIR":      t.TempDir(),
		"S3FLOW_METRICS_LISTEN": "[::1]:9191",
	})
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.MetricsListen != "[::1]:9191" {
		t.Fatalf("metrics listen address = %q, want [::1]:9191", cfg.MetricsListen)
	}
}

func TestLoadRejectsInvalidMetricsListenAddress(t *testing.T) {
	_, err := Load(map[string]string{
		"S3FLOW_STATE_DIR":      t.TempDir(),
		"S3FLOW_METRICS_LISTEN": "http://127.0.0.1:9090",
	})
	if err == nil {
		t.Fatal("expected URL-shaped metrics address to be rejected")
	}
}
