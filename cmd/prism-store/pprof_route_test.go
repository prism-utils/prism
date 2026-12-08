package main

import (
	"testing"

	"github.com/prism-utils/prism/internal/store/metrics"
)

func TestPublicMuxHasNoPprofWhetherEnabledOrNot(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(enabledLabel(enabled), func(t *testing.T) {
			cfg, eng, logger := metricsFixture(t, metrics.Config{Enabled: true, Path: metrics.DefaultPath})
			cfg.pprofEnabled = enabled
			cfg.pprofAddr = "127.0.0.1:0"
			mux := newServeMux(cfg, eng, logger, planePublic, nil, nil, nil)
			for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/cmdline"} {
				code, _ := getBody(t, mux, path)
				if code != 404 {
					t.Fatalf("public mux %s with pprofEnabled=%v = %d, want 404", path, enabled, code)
				}
			}
		})
	}
}

func TestAdminMuxHasNoPprofWhetherEnabledOrNot(t *testing.T) {
	cfg, eng, logger := metricsFixture(t, metrics.Config{Enabled: true, Path: metrics.DefaultPath})
	cfg.adminListenAddr = ":9090"
	cfg.pprofEnabled = true
	mux := newServeMux(cfg, eng, logger, planeAdmin, nil, nil, nil)
	code, _ := getBody(t, mux, "/debug/pprof/")
	if code != 404 {
		t.Fatalf("admin mux /debug/pprof/ = %d, want 404", code)
	}
}

func TestLoadConfigPprofDefaultsOff(t *testing.T) {
	clearStoreEnv(t)
	cfg := loadConfig()
	if cfg.pprofEnabled {
		t.Fatal("PRISM_PPROF_ENABLED default = true, want false")
	}
	if cfg.pprofAddr != "127.0.0.1:6060" {
		t.Fatalf("PRISM_PPROF_ADDR default = %q, want 127.0.0.1:6060", cfg.pprofAddr)
	}
}

func TestLoadConfigPprofEnv(t *testing.T) {
	clearStoreEnv(t)
	t.Setenv("PRISM_PPROF_ENABLED", "true")
	t.Setenv("PRISM_PPROF_ADDR", "127.0.0.1:17061")
	cfg := loadConfig()
	if !cfg.pprofEnabled {
		t.Fatal("PRISM_PPROF_ENABLED=true was not honored")
	}
	if cfg.pprofAddr != "127.0.0.1:17061" {
		t.Fatalf("PRISM_PPROF_ADDR = %q", cfg.pprofAddr)
	}
}

func TestLoadConfigDuckDBBudgetSplit(t *testing.T) {
	clearStoreEnv(t)
	t.Setenv("DUCKDB_MEMORY_LIMIT", "307MB")
	cfg := loadConfig()
	if cfg.engineDuckDBLimit() != "205MB" {
		t.Fatalf("engine DuckDB = %q, want 205MB", cfg.engineDuckDBLimit())
	}
	if cfg.extraDuckDBLimit() != "102MB" {
		t.Fatalf("ephemeral DuckDB = %q, want 102MB", cfg.extraDuckDBLimit())
	}
	t.Setenv("PRISM_EPHEMERAL_DUCKDB_MEMORY", "64MB")
	cfg = loadConfig()
	if cfg.engineDuckDBLimit() != "243MB" || cfg.extraDuckDBLimit() != "64MB" {
		t.Fatalf("override split engine=%q extra=%q", cfg.engineDuckDBLimit(), cfg.extraDuckDBLimit())
	}
}

func TestApplyPprofCLIOverridesEnv(t *testing.T) {
	cfg := serverConfig{pprofEnabled: false, pprofAddr: "127.0.0.1:6060"}
	applyPprofCLI(&cfg, []string{"-pprof", "-pprof-addr", "127.0.0.1:17062"})
	if !cfg.pprofEnabled {
		t.Fatal("-pprof did not enable pprof")
	}
	if cfg.pprofAddr != "127.0.0.1:17062" {
		t.Fatalf("-pprof-addr = %q", cfg.pprofAddr)
	}
}

func enabledLabel(on bool) string {
	if on {
		return "enabled"
	}
	return "disabled"
}
