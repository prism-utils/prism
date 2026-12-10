package main

import "testing"

func TestLoadConfigMaterializationRetentionDefault365(t *testing.T) {
	clearStoreEnv(t)
	cfg := loadConfig()
	if cfg.materializationRetentionDays != 365 {
		t.Fatalf("materializationRetentionDays = %d, want 365", cfg.materializationRetentionDays)
	}
}

func TestLoadConfigMaterializationRetentionFromEnv(t *testing.T) {
	clearStoreEnv(t)
	t.Setenv("MATERIALIZATION_RETENTION_DAYS", "180")
	cfg := loadConfig()
	if cfg.materializationRetentionDays != 180 {
		t.Fatalf("materializationRetentionDays = %d, want 180", cfg.materializationRetentionDays)
	}
}
