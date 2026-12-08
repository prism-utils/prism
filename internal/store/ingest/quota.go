package ingest

import (
	"log/slog"
	"sync"
	"time"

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

// byteRate is a per-tenant token bucket that refills to capacity once per
// minute. Rejected windows do not consume tokens.
type byteRate struct {
	mu     sync.Mutex
	tokens map[string]float64
	last   map[string]time.Time
}

func (b *byteRate) admit(tenant string, n, capacity int64, now time.Time) bool {
	if capacity <= 0 {
		return true
	}
	if b.tokens == nil {
		b.tokens = make(map[string]float64)
		b.last = make(map[string]time.Time)
	}
	refillPerSec := float64(capacity) / 60
	b.mu.Lock()
	defer b.mu.Unlock()
	tok := float64(capacity)
	if last, ok := b.last[tenant]; ok {
		elapsed := now.Sub(last).Seconds()
		if elapsed < 0 {
			elapsed = 0
		}
		tok = b.tokens[tenant] + elapsed*refillPerSec
		if tok > float64(capacity) {
			tok = float64(capacity)
		}
	}
	if float64(n) > tok {
		b.tokens[tenant] = tok
		b.last[tenant] = now
		return false
	}
	b.tokens[tenant] = tok - float64(n)
	b.last[tenant] = now
	return true
}

func (c *Config) rate() *byteRate {
	if c == nil {
		return nil
	}
	if c.Bytes == nil {
		c.Bytes = &byteRate{tokens: make(map[string]float64), last: make(map[string]time.Time)}
	}
	return c.Bytes
}

func (c *Config) now() time.Time {
	if c != nil && c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *Config) quotaEnabled() bool {
	return c != nil && (c.MaxSeriesPerTenant > 0 || c.MaxIngestBytesPerTenantPerMin > 0)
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

// admitQuota applies metrics-only flood brakes. Logs and alert-events must not
// call this. ok=false means 429 the whole window. land is the (possibly
// series-filtered) body to insert; nil land with ok=true means use payload.
func admitQuota(cfg *Config, eng *engine.Engine, logger *slog.Logger, ns string, payload []byte, isDuckDB bool) (ok bool, land []byte) {
	if !cfg.quotaEnabled() {
		return true, nil
	}
	n := int64(len(payload))
	if cfg.MaxIngestBytesPerTenantPerMin > 0 {
		if !cfg.rate().admit(ns, n, cfg.MaxIngestBytesPerTenantPerMin, cfg.now()) {
			dropOverLimit(cfg, logger, ns, DropReasonBytes, n, cfg.MaxIngestBytesPerTenantPerMin)
			return false, nil
		}
	}
	if cfg.MaxSeriesPerTenant <= 0 || eng == nil || isDuckDB || n == 0 {
		return true, nil
	}
	filtered, dropped, err := filterNewSeriesOverLimit(eng, ns, payload, cfg.MaxSeriesPerTenant)
	if err != nil {
		if logger != nil {
			logger.Error("ingest series filter failed", "ns", ns, "err", err)
		}
		dropOverLimit(cfg, logger, ns, DropReasonSeries, 0, cfg.MaxSeriesPerTenant)
		return false, nil
	}
	if dropped > 0 {
		dropOverLimit(cfg, logger, ns, DropReasonSeries, int64(dropped), cfg.MaxSeriesPerTenant)
	}
	if filtered == nil && dropped > 0 {
		return false, nil
	}
	if filtered != nil {
		return true, filtered
	}
	return true, nil
}

func filterNewSeriesOverLimit(eng *engine.Engine, ns string, payload []byte, limit int64) (filtered []byte, dropped int, err error) {
	window, err := eng.WindowSeriesKeys(payload)
	if err != nil {
		return nil, 0, err
	}
	if len(window) == 0 {
		return nil, 0, nil
	}
	cached, err := eng.CachedHotSeries(ns)
	if err != nil {
		return nil, 0, err
	}
	remaining := limit - int64(len(cached))
	if remaining < 0 {
		remaining = 0
	}
	keep := make(map[string]struct{}, len(window))
	var newKept []string
	for _, k := range window {
		if _, ok := cached[k]; ok {
			keep[k] = struct{}{}
			continue
		}
		if remaining > 0 {
			keep[k] = struct{}{}
			newKept = append(newKept, k)
			remaining--
			continue
		}
		dropped++
	}
	if dropped == 0 {
		eng.NoteSeries(ns, newKept)
		return nil, 0, nil
	}
	if len(keep) == 0 {
		return nil, dropped, nil
	}
	out, err := eng.FilterParquetKeepSeries(payload, keep)
	if err != nil {
		return nil, dropped, err
	}
	eng.NoteSeries(ns, newKept)
	return out, dropped, nil
}

func commitQuotaBytes(cfg *Config, ns string, n int64) {
	// Token bucket deducts on admit; this is a no-op kept so call sites stay
	// obvious. Capacity is per-minute, not process-lifetime.
	_ = cfg
	_ = ns
	_ = n
}
