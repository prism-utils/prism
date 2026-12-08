package ingest

import (
	"log/slog"
	"sync"

	"github.com/prism-utils/prism/internal/store/engine"
)

// Drop reason labels for prism_store_ingest_dropped_total. Closed set.
const (
	DropReasonSeries = "series"
	DropReasonBytes  = "bytes"
)

// DropRecorder records one rejected ingest window. Implemented by the
// Prometheus registry; nil is a no-op.
type DropRecorder interface {
	RecordIngestDrop(reason string)
}

// byteTracker remembers accepted ingest bytes per tenant for the process
// lifetime. Limits are a flood brake, not a durable quota.
type byteTracker struct {
	mu   sync.Mutex
	used map[string]int64
}

func (t *byteTracker) wouldExceed(tenant string, add, max int64) bool {
	if max <= 0 {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.used[tenant]+add > max
}

func (t *byteTracker) add(tenant string, n int64) {
	if n <= 0 {
		return
	}
	t.mu.Lock()
	if t.used == nil {
		t.used = make(map[string]int64)
	}
	t.used[tenant] += n
	t.mu.Unlock()
}

func (c *Config) tracker() *byteTracker {
	if c == nil {
		return nil
	}
	c.quotaOnce.Do(func() {
		c.quotaBytes = &byteTracker{used: make(map[string]int64)}
	})
	return c.quotaBytes
}

func (c *Config) quotaEnabled() bool {
	return c != nil && (c.MaxSeriesPerTenant > 0 || c.MaxIngestBytesPerTenant > 0)
}

func dropOverLimit(cfg *Config, logger *slog.Logger, ns, reason string, used, limit int64) {
	if logger != nil {
		logger.Warn("ingest dropped over tenant limit",
			"ns", ns, "reason", reason, "used", used, "limit", limit)
	}
	if cfg != nil && cfg.Drop != nil {
		cfg.Drop.RecordIngestDrop(reason)
	}
}

// admitQuota returns false when the window must be dropped (429) and not landed.
func admitQuota(cfg *Config, eng *engine.Engine, logger *slog.Logger, ns string, payload []byte, isDuckDB bool) bool {
	if !cfg.quotaEnabled() {
		return true
	}
	n := int64(len(payload))
	if cfg.MaxIngestBytesPerTenant > 0 {
		tr := cfg.tracker()
		if tr.wouldExceed(ns, n, cfg.MaxIngestBytesPerTenant) {
			dropOverLimit(cfg, logger, ns, DropReasonBytes, 0, cfg.MaxIngestBytesPerTenant)
			return false
		}
	}
	if cfg.MaxSeriesPerTenant > 0 && eng != nil && !isDuckDB && n > 0 {
		count, err := eng.SeriesCountUnionWindow(ns, payload)
		if err != nil {
			if logger != nil {
				logger.Error("ingest series count failed", "ns", ns, "err", err)
			}
			return true
		}
		if count > cfg.MaxSeriesPerTenant {
			dropOverLimit(cfg, logger, ns, DropReasonSeries, count, cfg.MaxSeriesPerTenant)
			return false
		}
	}
	return true
}

func commitQuotaBytes(cfg *Config, ns string, n int64) {
	if cfg == nil || cfg.MaxIngestBytesPerTenant <= 0 || n <= 0 {
		return
	}
	cfg.tracker().add(ns, n)
}
