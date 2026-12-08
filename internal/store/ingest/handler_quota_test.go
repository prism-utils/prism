package ingest_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/ingest"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

type dropRec struct{ reasons []string }

func (d *dropRec) RecordIngestDrop(reason string) {
	d.reasons = append(d.reasons, reason)
}

func quotaServer(t *testing.T, cfg *ingest.Config) (*httptest.Server, *engine.Engine, *dropRec) {
	t.Helper()
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	drop := &dropRec{}
	if len(cfg.AllowedArtifacts) == 0 {
		cfg.AllowedArtifacts = []string{"metrics-raw"}
	}
	cfg.MaxBodyBytes = 1 << 20
	cfg.AuthMode = ingest.AuthNone
	cfg.Drop = drop
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.Handle(ingest.IngestRoutePattern(""), ingest.Handler(cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, eng, drop
}

func postWindow(t *testing.T, srv *httptest.Server, rows []testparquet.Row) *http.Response {
	t.Helper()
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", rows)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	body, err := io.ReadAll(f)
	if err != nil {
		t.Fatal(err)
	}
	req := newIngestReq(t, ingestURL(srv.URL, "", testTenant, "metrics-raw"), bytes.NewReader(body))
	return doIngestReq(t, req)
}

func TestIngestSeriesLimitDropsSecondDistinctSeries(t *testing.T) {
	srv, eng, drop := quotaServer(t, &ingest.Config{MaxSeriesPerTenant: 1})

	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1}})
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first window: want 204, got %d", resp.StatusCode)
	}

	resp2 := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 2}})
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second series: want 429, got %d", resp2.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 1 {
		t.Fatalf("hot rows = %d, want 1 (dropped window must not land)", c)
	}
	if len(drop.reasons) != 1 || drop.reasons[0] != ingest.DropReasonSeries {
		t.Fatalf("drop reasons = %v, want [series]", drop.reasons)
	}
}

func TestIngestSeriesLimitDropsOnlyNewSeriesInMixedWindow(t *testing.T) {
	srv, eng, drop := quotaServer(t, &ingest.Config{MaxSeriesPerTenant: 1})
	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1}})
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first: want 204, got %d", resp.StatusCode)
	}

	resp2 := postWindow(t, srv, []testparquet.Row{
		{Name: "up", Labels: `{"job":"a"}`, Value: 2, TimestampMs: 2},
		{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 3},
	})
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("mixed window: want 204 (known series kept), got %d", resp2.StatusCode)
	}
	n, err := eng.HotSeriesCount(testTenant)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("hot series = %d, want 1 (new series dropped)", n)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 2 {
		t.Fatalf("hot rows = %d, want 2 (known series landed)", c)
	}
	if len(drop.reasons) != 1 || drop.reasons[0] != ingest.DropReasonSeries {
		t.Fatalf("drop reasons = %v, want [series]", drop.reasons)
	}
}

func TestIngestSeriesLimitAllowsSameSeriesAgain(t *testing.T) {
	srv, eng, drop := quotaServer(t, &ingest.Config{MaxSeriesPerTenant: 1})
	row := []testparquet.Row{{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1}}
	resp := postWindow(t, srv, row)
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first: want 204, got %d", resp.StatusCode)
	}
	resp2 := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"a"}`, Value: 2, TimestampMs: 2}})
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("same series: want 204, got %d", resp2.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 2 {
		t.Fatalf("hot rows = %d, want 2", c)
	}
	if len(drop.reasons) != 0 {
		t.Fatalf("unexpected drops %v", drop.reasons)
	}
}

func TestLogsAcceptedWhenOverSeriesLimit(t *testing.T) {
	srv, _, drop := quotaServer(t, &ingest.Config{
		MaxSeriesPerTenant: 1,
		AllowedArtifacts:   []string{"metrics-raw", "logs-raw"},
	})
	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1}})
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("metrics: want 204, got %d", resp.StatusCode)
	}
	resp2 := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 2}})
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("metrics overflow: want 429, got %d", resp2.StatusCode)
	}

	logPath := t.TempDir() + "/logs.parquet"
	testparquet.WriteLogsRawFile(t, logPath, []testparquet.LogRow{{Message: "hello", Format: "plain"}})
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	req := newIngestReq(t, ingestURL(srv.URL, "", testTenant, "logs-raw"), bytes.NewReader(raw))
	resp3 := doIngestReq(t, req)
	defer closeResp(t, resp3)
	if resp3.StatusCode != http.StatusNoContent {
		t.Fatalf("logs while over series cap: want 204, got %d", resp3.StatusCode)
	}
	if len(drop.reasons) != 1 {
		t.Fatalf("log ingest must not add drops, got %v", drop.reasons)
	}
}

func TestIngestBytesRateDropsThenRefills(t *testing.T) {
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 1, TimestampMs: 0},
	})
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	cfg := &ingest.Config{
		MaxIngestBytesPerTenantPerMin: int64(len(raw)),
		Now:                           func() time.Time { return clock },
	}
	srv, eng, drop := quotaServer(t, cfg)

	req := newIngestReq(t, ingestURL(srv.URL, "", testTenant, "metrics-raw"), bytes.NewReader(raw))
	resp := doIngestReq(t, req)
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first: want 204, got %d", resp.StatusCode)
	}

	req2 := newIngestReq(t, ingestURL(srv.URL, "", testTenant, "metrics-raw"), bytes.NewReader(raw))
	resp2 := doIngestReq(t, req2)
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("over bytes: want 429, got %d", resp2.StatusCode)
	}

	clock = clock.Add(61 * time.Second)
	req3 := newIngestReq(t, ingestURL(srv.URL, "", testTenant, "metrics-raw"), bytes.NewReader(raw))
	resp3 := doIngestReq(t, req3)
	defer closeResp(t, resp3)
	if resp3.StatusCode != http.StatusNoContent {
		t.Fatalf("after refill: want 204, got %d", resp3.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 2 {
		t.Fatalf("hot rows = %d, want 2", c)
	}
	if len(drop.reasons) != 1 || drop.reasons[0] != ingest.DropReasonBytes {
		t.Fatalf("drop reasons = %v, want [bytes]", drop.reasons)
	}
}

func heapInuseQuota() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapInuse
}

func TestIngestSeriesLimitHeapBoundedAt125k(t *testing.T) {
	const nSeries = 125000
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour, MemoryLimit: "307MB"}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	hot := filepath.Join(t.TempDir(), "hot.parquet")
	testparquet.WriteNDistinctSeries(t, hot, nSeries)
	f, err := os.Open(hot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(testTenant, f); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	got, err := eng.HotSeriesCount(testTenant)
	if err != nil {
		t.Fatal(err)
	}
	if got != nSeries {
		t.Fatalf("seeded %d series, HotSeriesCount=%d", nSeries, got)
	}

	cfg := &ingest.Config{
		AllowedArtifacts:   []string{"metrics-raw"},
		MaxBodyBytes:       1 << 20,
		AuthMode:           ingest.AuthNone,
		MaxSeriesPerTenant: 250000,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.Handle(ingest.IngestRoutePattern(""), ingest.Handler(cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	before := heapInuseQuota()
	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"new"}`, Value: 1, TimestampMs: 1}})
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("small window under cap: want 204, got %d", resp.StatusCode)
	}
	after := heapInuseQuota()
	delta := int64(after) - int64(before)
	t.Logf("heap before=%d after=%d delta=%d", before, after, delta)
	const maxDelta = 8 << 20
	if delta > maxDelta {
		t.Fatalf("series filter retained %d bytes of Go heap at %d hot series (bound %d)", delta, nSeries, maxDelta)
	}
}

func TestIngestZeroLimitsHeapBoundedAt125k(t *testing.T) {
	const nSeries = 125000
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour, MemoryLimit: "307MB"}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	hot := filepath.Join(t.TempDir(), "hot.parquet")
	testparquet.WriteNDistinctSeries(t, hot, nSeries)
	f, err := os.Open(hot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(testTenant, f); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfg := &ingest.Config{
		AllowedArtifacts: []string{"metrics-raw"},
		MaxBodyBytes:     1 << 20,
		AuthMode:         ingest.AuthNone,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.Handle(ingest.IngestRoutePattern(""), ingest.Handler(cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	before := heapInuseQuota()
	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"new"}`, Value: 1, TimestampMs: 1}})
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("zero limits: want 204, got %d", resp.StatusCode)
	}
	after := heapInuseQuota()
	delta := int64(after) - int64(before)
	t.Logf("zero-limits heap before=%d after=%d delta=%d", before, after, delta)
	const maxDelta = 8 << 20
	if delta > maxDelta {
		t.Fatalf("limits unset retained %d bytes of Go heap at %d hot series (bound %d)", delta, nSeries, maxDelta)
	}
}

func TestIngestUnderCapSkipsExceptAgainstHot(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, clock)
	t.Cleanup(func() { _ = eng.Close() })
	var logBuf strings.Builder
	eng.SetLogger(slog.New(slog.NewTextHandler(&logBuf, nil)))

	seed := filepath.Join(t.TempDir(), "seed.parquet")
	testparquet.WriteNDistinctSeries(t, seed, 50)
	f, err := os.Open(seed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(testTenant, f); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfg := &ingest.Config{
		AllowedArtifacts:   []string{"metrics-raw"},
		MaxBodyBytes:       1 << 20,
		AuthMode:           ingest.AuthNone,
		MaxSeriesPerTenant: 250000,
	}
	mux := http.NewServeMux()
	mux.Handle(ingest.IngestRoutePattern(""), ingest.Handler(cfg, eng, slog.New(slog.NewTextHandler(io.Discard, nil))))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	for i := 0; i < 3; i++ {
		resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"new"}`, Value: 1, TimestampMs: int64(i + 1)}})
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("ingest %d: want 204, got %d", i, resp.StatusCode)
		}
		_ = resp.Body.Close()
	}
	logs := logBuf.String()
	if strings.Contains(logs, "hot series except") {
		t.Fatalf("EXCEPT against hot ran under cap:\n%s", logs)
	}
	if n := strings.Count(logs, "hot series count refresh"); n != 1 {
		t.Fatalf("COUNT DISTINCT refresh count = %d, want 1 (TTL cache, not per ingest):\n%s", n, logs)
	}
}

func TestIngestQuotaDisabledZeroLimits(t *testing.T) {
	srv, _, drop := quotaServer(t, &ingest.Config{})
	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: "{}", Value: 1, TimestampMs: 0}})
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("want 204, got %d", resp.StatusCode)
	}
	if len(drop.reasons) != 0 {
		t.Fatalf("drops = %v", drop.reasons)
	}
}

func TestIngestSeriesLimitLogLine(t *testing.T) {
	var buf strings.Builder
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	cfg := ingest.Config{
		AllowedArtifacts:   []string{"metrics-raw"},
		MaxBodyBytes:       1 << 20,
		AuthMode:           ingest.AuthNone,
		MaxSeriesPerTenant: 1,
	}
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	mux := http.NewServeMux()
	mux.Handle(ingest.IngestRoutePattern(""), ingest.Handler(&cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	resp := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1}})
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first: want 204, got %d", resp.StatusCode)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	resp2 := postWindow(t, srv, []testparquet.Row{{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 2}})
	defer func() { _ = resp2.Body.Close() }()
	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("want 429, got %d", resp2.StatusCode)
	}
	if !strings.Contains(buf.String(), "ingest dropped over tenant limit") {
		t.Fatalf("log missing drop line: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "reason=series") {
		t.Fatalf("log missing reason=series: %s", buf.String())
	}
}
