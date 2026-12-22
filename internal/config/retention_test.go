package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRetentionDefaultsAndValidation(t *testing.T) {
	cfg := Default()
	r := cfg.Retention
	if r.Mode != RetentionModeCleanup || r.MaxMessagesPerConversation != 1000 || r.MaxAgeDays != 30 ||
		r.SweepIntervalMinutes != 60 || r.BatchSize != 500 {
		t.Fatalf("retention 默认值不符: %+v", r)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("默认 retention 应合法: %v", err)
	}

	bad := []func(*Config){
		func(c *Config) { c.Retention.Mode = "wat" },
		func(c *Config) { c.Retention.MaxMessagesPerConversation = -1 },
		func(c *Config) { c.Retention.MaxAgeDays = -1 },
		func(c *Config) { c.Retention.SweepIntervalMinutes = 0 },
		func(c *Config) { c.Retention.BatchSize = 0 },
		func(c *Config) { c.Retention.BatchSize = RetentionMaxBatchSize + 1 },
		func(c *Config) { c.Retention.MaxMessagesPerConversation = 0; c.Retention.MaxAgeDays = 0 },
	}
	for i, mutate := range bad {
		cfg := Default()
		mutate(&cfg)
		if err := cfg.Validate(); err == nil {
			t.Fatalf("非法 retention 用例 %d 应拒绝: %+v", i, cfg.Retention)
		}
	}
	full := Default()
	full.Retention.Mode = RetentionModeFull
	full.Retention.MaxMessagesPerConversation = 0
	full.Retention.MaxAgeDays = 0
	if err := full.Validate(); err != nil {
		t.Fatalf("mode=full 时阈值可全为0: %v", err)
	}
}

func TestRetentionJSONAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"retention":{"mode":"cleanup","maxMessagesPerConversation":500,"maxAgeDays":7,"sweepIntervalMinutes":15,"batchSize":100}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := Load(path)
	if err != nil {
		t.Fatalf("Load JSON: %v", err)
	}
	if cfg.Retention.Mode != RetentionModeCleanup || cfg.Retention.MaxMessagesPerConversation != 500 ||
		cfg.Retention.MaxAgeDays != 7 || cfg.Retention.SweepIntervalMinutes != 15 || cfg.Retention.BatchSize != 100 {
		t.Fatalf("JSON retention 未生效: %+v", cfg.Retention)
	}

	t.Setenv("POD_SERVER_RETENTION_MODE", "full")
	t.Setenv("POD_SERVER_RETENTION_MAX_MESSAGES_PER_CONVERSATION", "111")
	t.Setenv("POD_SERVER_RETENTION_MAX_AGE_DAYS", "22")
	t.Setenv("POD_SERVER_RETENTION_SWEEP_INTERVAL_MINUTES", "33")
	t.Setenv("POD_SERVER_RETENTION_BATCH_SIZE", "44")
	cfg, _, err = Load(path)
	if err != nil {
		t.Fatalf("Load env: %v", err)
	}
	if cfg.Retention.Mode != RetentionModeFull || cfg.Retention.MaxMessagesPerConversation != 111 ||
		cfg.Retention.MaxAgeDays != 22 || cfg.Retention.SweepIntervalMinutes != 33 || cfg.Retention.BatchSize != 44 {
		t.Fatalf("env retention 未生效: %+v", cfg.Retention)
	}
}
