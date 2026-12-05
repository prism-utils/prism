package query

import (
	"os"
	"strings"
	"time"
)

const defaultHotSnapshotAge = 15 * time.Second
const defaultResultCacheTTL = 15 * time.Second

func applyPromQLPerfEnv(cfg *PromQLConfig) {
	if cfg == nil {
		return
	}
	if v := os.Getenv("QUERY_SINGLEFLIGHT"); v != "" {
		if b, err := parseBool(v); err == nil {
			cfg.DisableSingleflight = !b
		}
	}
	if v := os.Getenv("QUERY_RESULT_CACHE"); v != "" {
		if b, err := parseBool(v); err == nil {
			cfg.ResultCache = b
		}
	}
	if v := os.Getenv("HOT_SNAPSHOT_ON_QUERY"); v != "" {
		if b, err := parseBool(v); err == nil {
			cfg.SkipQuerySnapshot = !b
		}
	}
	if v := strings.TrimSpace(os.Getenv("PRISM_SANDBOX_POOL")); v != "" {
		cfg.SandboxPoolMode = strings.ToLower(v)
	}
	if v := os.Getenv("HOT_SNAPSHOT_SECONDS"); v != "" {
		if n, err := parsePositiveInt(v); err == nil {
			cfg.HotSnapshotAge = time.Duration(n) * time.Second
		}
	}
	if v := os.Getenv("METRICS_LABEL_INDEX"); v != "" {
		if b, err := parseBool(v); err == nil {
			cfg.EnableMetricsLabelIndex = b
		}
	}
}

func applySQLPerfEnv(cfg *SQLConfig) {
	if cfg == nil {
		return
	}
	if v := os.Getenv("HOT_SNAPSHOT_ON_QUERY"); v != "" {
		if b, err := parseBool(v); err == nil {
			cfg.SkipQuerySnapshot = !b
		}
	}
	if v := strings.TrimSpace(os.Getenv("PRISM_SANDBOX_POOL")); v != "" {
		cfg.SandboxPoolMode = strings.ToLower(v)
	}
	if v := os.Getenv("HOT_SNAPSHOT_SECONDS"); v != "" {
		if n, err := parsePositiveInt(v); err == nil {
			cfg.HotSnapshotAge = time.Duration(n) * time.Second
		}
	}
}

func applyLokiPerfEnv(cfg *LokiConfig) {
	if cfg == nil {
		return
	}
	if v := os.Getenv("LOGS_BLOOM_PRUNE"); v != "" {
		if b, err := parseBool(v); err == nil {
			cfg.LogsBloomPrune = b
		}
	}
}

func hotSnapshotAge(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultHotSnapshotAge
	}
	return d
}

func resultCacheTTL(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultResultCacheTTL
	}
	if d > defaultResultCacheTTL {
		return defaultResultCacheTTL
	}
	return d
}
