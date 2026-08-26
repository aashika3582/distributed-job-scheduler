package config

import (
	"os"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	// Clear env to test defaults
	envVars := []string{
		"HTTP_PORT", "POSTGRES_HOST", "REDIS_ADDR",
		"SCHEDULER_ID", "WORKER_CONCURRENCY",
	}
	for _, v := range envVars {
		os.Unsetenv(v)
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}

	if cfg.Server.HTTPPort != 8080 {
		t.Errorf("expected default HTTP port 8080, got %d", cfg.Server.HTTPPort)
	}
	if cfg.Scheduler.PollInterval != 200*time.Millisecond {
		t.Errorf("expected 200ms poll interval, got %v", cfg.Scheduler.PollInterval)
	}
	if cfg.Worker.Concurrency != 10 {
		t.Errorf("expected 10 concurrency, got %d", cfg.Worker.Concurrency)
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	os.Setenv("HTTP_PORT", "9999")
	os.Setenv("POSTGRES_HOST", "pg.example.com")
	os.Setenv("SCHEDULER_ID", "prod-scheduler")
	defer os.Unsetenv("HTTP_PORT")
	defer os.Unsetenv("POSTGRES_HOST")
	defer os.Unsetenv("SCHEDULER_ID")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}

	if cfg.Server.HTTPPort != 9999 {
		t.Errorf("expected HTTP port 9999, got %d", cfg.Server.HTTPPort)
	}
	if cfg.Postgres.Host != "pg.example.com" {
		t.Errorf("expected Postgres host pg.example.com, got %s", cfg.Postgres.Host)
	}
	if cfg.Scheduler.ID != "prod-scheduler" {
		t.Errorf("expected scheduler ID prod-scheduler, got %s", cfg.Scheduler.ID)
	}
}

func TestPostgresDSN(t *testing.T) {
	cfg := PostgresConfig{
		Host:     "localhost",
		Port:     5432,
		User:     "scheduler",
		Password: "secret",
		DBName:   "scheduler",
		SSLMode:  "disable",
	}

	dsn := cfg.DSN()
	if dsn == "" {
		t.Error("DSN should not be empty")
	}
	// DSN should contain key parts
	for _, expected := range []string{"localhost", "scheduler", "secret", "disable"} {
		if !contains(dsn, expected) {
			t.Errorf("DSN should contain %q, got %q", expected, dsn)
		}
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsHelper(s, substr))
}

func containsHelper(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
