package query

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestPromQLResultCacheHitsSecondIdenticalQuery(t *testing.T) {
	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)
	var opens atomic.Int64
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.ResultCache = true
		c.ResultCacheTTL = 15 * time.Second
		c.DisableSingleflight = true
		c.onSandboxOpen = func() { opens.Add(1) }
	})

	target := rangeURL(srv.URL, `up`)
	if code := flightGet(t, context.Background(), target); code != 200 {
		t.Fatalf("first status=%d want 200", code)
	}
	if code := flightGet(t, context.Background(), target); code != 200 {
		t.Fatalf("second status=%d want 200", code)
	}
	if n := opens.Load(); n != 1 {
		t.Fatalf("sandbox opens=%d want 1 when result cache hits", n)
	}
}

func TestPromQLResultCacheDisabledAlwaysReexecs(t *testing.T) {
	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)
	var opens atomic.Int64
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.ResultCache = false
		c.DisableSingleflight = true
		c.onSandboxOpen = func() { opens.Add(1) }
	})

	target := rangeURL(srv.URL, `up`)
	if code := flightGet(t, context.Background(), target); code != 200 {
		t.Fatalf("first status=%d want 200", code)
	}
	if code := flightGet(t, context.Background(), target); code != 200 {
		t.Fatalf("second status=%d want 200", code)
	}
	if n := opens.Load(); n != 2 {
		t.Fatalf("sandbox opens=%d want 2 when result cache is off", n)
	}
}

func TestPromQLResultCacheDoesNotStoreErrors(t *testing.T) {
	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.ResultCache = true
		c.ResultCacheTTL = 15 * time.Second
		c.DisableSingleflight = true
	})

	bad := rangeURL(srv.URL, `{`)
	c1 := flightGet(t, context.Background(), bad)
	c2 := flightGet(t, context.Background(), bad)
	if c1 == http.StatusOK || c2 == http.StatusOK {
		t.Fatalf("error responses must not be cached as success: %d %d", c1, c2)
	}
	if code := flightGet(t, context.Background(), rangeURL(srv.URL, `up`)); code != http.StatusOK {
		t.Fatalf("good query status=%d want 200", code)
	}
}
