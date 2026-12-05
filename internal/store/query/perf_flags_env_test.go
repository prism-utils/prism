package query

import (
	"testing"
	"time"
)

func TestPromQLConfigFromEnvPerfDefaults(t *testing.T) {
	cfg := PromQLConfigFromEnv("/data", "", "", 0)
	if cfg.DisableSingleflight {
		t.Fatal("singleflight must be on by default")
	}
	if cfg.ResultCache {
		t.Fatal("result cache must be off by default")
	}
	if cfg.SkipQuerySnapshot {
		t.Fatal("HOT_SNAPSHOT_ON_QUERY default true means SkipQuerySnapshot false")
	}
	if cfg.SandboxPoolMode != "" && cfg.SandboxPoolMode != "off" {
		t.Fatalf("pool mode=%q want off/empty", cfg.SandboxPoolMode)
	}
	if cfg.EnableMetricsLabelIndex {
		t.Fatal("metrics label index must be off by default")
	}
}

func TestPromQLConfigFromEnvMetricsLabelIndex(t *testing.T) {
	t.Setenv("METRICS_LABEL_INDEX", "true")
	cfg := PromQLConfigFromEnv("/data", "", "", 0)
	if !cfg.EnableMetricsLabelIndex {
		t.Fatal("METRICS_LABEL_INDEX=true should enable the series index")
	}
}

func TestPromQLConfigFromEnvPerfOverrides(t *testing.T) {
	t.Setenv("QUERY_SINGLEFLIGHT", "false")
	t.Setenv("QUERY_RESULT_CACHE", "true")
	t.Setenv("HOT_SNAPSHOT_ON_QUERY", "false")
	t.Setenv("PRISM_SANDBOX_POOL", "bootstrap")
	t.Setenv("HOT_SNAPSHOT_SECONDS", "7")
	cfg := PromQLConfigFromEnv("/data", "", "", 0)
	if !cfg.DisableSingleflight {
		t.Fatal("QUERY_SINGLEFLIGHT=false should disable singleflight")
	}
	if !cfg.ResultCache {
		t.Fatal("QUERY_RESULT_CACHE=true should enable the cache")
	}
	if !cfg.SkipQuerySnapshot {
		t.Fatal("HOT_SNAPSHOT_ON_QUERY=false should set SkipQuerySnapshot")
	}
	if cfg.SandboxPoolMode != "bootstrap" {
		t.Fatalf("pool mode=%q want bootstrap", cfg.SandboxPoolMode)
	}
	if cfg.HotSnapshotAge != 7*time.Second {
		t.Fatalf("HotSnapshotAge=%s want 7s", cfg.HotSnapshotAge)
	}
}

func TestLokiLogsBloomPruneDefaultOff(t *testing.T) {
	cfg := LokiConfig{}
	applyLokiPerfEnv(&cfg)
	if cfg.LogsBloomPrune {
		t.Fatal("LOGS_BLOOM_PRUNE must default off")
	}
	t.Setenv("LOGS_BLOOM_PRUNE", "true")
	applyLokiPerfEnv(&cfg)
	if !cfg.LogsBloomPrune {
		t.Fatal("LOGS_BLOOM_PRUNE=true should enable prune")
	}
}
