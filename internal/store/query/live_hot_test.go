package query_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/query"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

const liveHotTenant = "user-6f3a9c2b-apps"

func hotSnapshotExists(t *testing.T, dataDir, tenant string) bool {
	t.Helper()
	for _, name := range []string{"current.parquet", "current.duckdb"} {
		_, err := os.Stat(filepath.Join(dataDir, tenant, "hot", name))
		if err == nil {
			return true
		}
		if !os.IsNotExist(err) {
			t.Fatalf("stat hot snapshot: %v", err)
		}
	}
	return false
}

func writerPromQLServer(t *testing.T, dataDir string, eng *engine.Engine) *httptest.Server {
	t.Helper()
	cfg := promConfig(dataDir, func(c *query.PromQLConfig) { c.RunJobs = true })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	h := query.PromQLHandler(cfg, eng, logger)
	for _, p := range query.PromQLRoutePatterns("") {
		mux.Handle(p, h)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func promQLVectorValues(t *testing.T, env promEnvelope) []string {
	t.Helper()
	var data promQueryData
	mustJSON(t, env.Data, &data)
	if data.ResultType != "vector" {
		t.Fatalf("resultType=%q want vector", data.ResultType)
	}
	var result []struct {
		Metric map[string]string `json:"metric"`
		Value  [2]any            `json:"value"`
	}
	mustJSON(t, data.Result, &result)
	out := make([]string, 0, len(result))
	for _, s := range result {
		v, _ := s.Value[1].(string)
		out = append(out, v)
	}
	return out
}

func TestWriterPromQLReadsLiveHotWithoutSnapshot(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time { return start })
	t.Cleanup(func() { _ = eng.Close() })

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `job="api"`, Value: 1, TimestampMs: start.UnixMilli()},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(liveHotTenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()
	if hotSnapshotExists(t, dataDir, liveHotTenant) {
		t.Fatal("precondition: hot/current.* must be absent before PromQL")
	}

	srv := writerPromQLServer(t, dataDir, eng)
	status, env := promGet(t, srv.URL+"/"+liveHotTenant+"/api/v1/query?query=up&time="+unixStr(start))
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("writer PromQL status=%d env=%+v (must read live hot without a snapshot)", status, env)
	}
	vals := promQLVectorValues(t, env)
	if len(vals) != 1 || vals[0] != "1" {
		t.Fatalf("writer PromQL values=%v want [1] from live hot_current", vals)
	}
	if hotSnapshotExists(t, dataDir, liveHotTenant) {
		t.Fatal("writer PromQL must not call ExportHotSnapshot; hot/current.* appeared")
	}
}

func TestWriterSQLReadsLiveHotWithoutSnapshot(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time { return start })
	t.Cleanup(func() { _ = eng.Close() })

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `job="api"`, Value: 1, TimestampMs: start.UnixMilli()},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(liveHotTenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()
	if hotSnapshotExists(t, dataDir, liveHotTenant) {
		t.Fatal("precondition: hot/current.* must be absent before /sql")
	}

	srv := testSQLServer(t, dataDir, sqlConfig(dataDir), eng)
	code, out := execSQL(t, srv, liveHotTenant, `SELECT COUNT(*) AS n FROM metrics`)
	if code != http.StatusOK {
		t.Fatalf("writer /sql status=%d want 200", code)
	}
	if out.RowCount != 1 || numericCell(t, out.Rows[0][0]) != 1 {
		t.Fatalf("writer /sql count=%+v want 1 from live hot", out)
	}
	if hotSnapshotExists(t, dataDir, liveHotTenant) {
		t.Fatal("writer /sql must not call ExportHotSnapshot; hot/current.* appeared")
	}
}

func TestPromQLReplicaCorruptEngineStill200(t *testing.T) {
	dataDir := t.TempDir()
	seedPromMetrics(t, dataDir)
	enginePath := filepath.Join(dataDir, promTenant, "engine.duckdb")
	if err := os.WriteFile(enginePath, []byte("corrupt-not-a-duckdb-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	rEng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = rEng.Close() })

	cfg := promConfig(dataDir, func(c *query.PromQLConfig) { c.RunJobs = false })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	h := query.PromQLHandler(cfg, rEng, logger)
	for _, p := range query.PromQLRoutePatterns("") {
		mux.Handle(p, h)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	end := promBase.Add(45 * time.Second)
	status, env := promGet(t, srv.URL+"/"+promTenant+"/api/v1/query?query=up&time="+unixStr(end))
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("replica PromQL status=%d env=%+v (must not open engine.duckdb)", status, env)
	}
}

func TestSQLInsertIntoHotCurrentIs400(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time { return start })
	t.Cleanup(func() { _ = eng.Close() })

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 1, TimestampMs: 0},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(liveHotTenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()

	srv := testSQLServer(t, dataDir, sqlConfig(dataDir), eng)
	for _, sqlText := range []string{
		`INSERT INTO hot_current SELECT * FROM hot_current`,
		`INSERT INTO hot_prev SELECT * FROM hot_current`,
		`WITH x AS (SELECT 1) INSERT INTO hot_current SELECT * FROM x`,
	} {
		execSQLExpect400(t, srv, liveHotTenant, sqlText)
	}
}

func TestWriterPromQLDoesNotDoubleCountSnapshotAndLiveHot(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time { return start })
	t.Cleanup(func() { _ = eng.Close() })

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `job="api"`, Value: 1, TimestampMs: start.UnixMilli()},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(liveHotTenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()
	if err := eng.ExportHotSnapshot(liveHotTenant); err != nil {
		t.Fatalf("export snapshot: %v", err)
	}
	if !hotSnapshotExists(t, dataDir, liveHotTenant) {
		t.Fatal("expected ticker-style hot/current.* after ExportHotSnapshot")
	}

	srv := writerPromQLServer(t, dataDir, eng)
	status, env := promGet(t, srv.URL+"/"+liveHotTenant+"/api/v1/query?query="+urlq("sum(up)")+"&time="+unixStr(start))
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("status=%d env=%+v", status, env)
	}
	vals := promQLVectorValues(t, env)
	if len(vals) != 1 || vals[0] != "1" {
		t.Fatalf("sum(up)=%v want [1] (live hot must not union hot/current.*)", vals)
	}
}

func TestPromQLConcurrentFlushDue(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	var mu sync.Mutex
	clk := start
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: 50 * time.Millisecond}, func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clk
	})
	t.Cleanup(func() { _ = eng.Close() })

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `job="api"`, Value: 1, TimestampMs: start.UnixMilli()},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(liveHotTenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()

	mu.Lock()
	clk = start.Add(time.Second)
	mu.Unlock()

	srv := writerPromQLServer(t, dataDir, eng)
	target := srv.URL + "/" + liveHotTenant + "/api/v1/query?query=up&time=" + unixStr(start)

	const n = 8
	var wg sync.WaitGroup
	errCh := make(chan string, n+1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := eng.FlushDue(); err != nil {
			errCh <- "flush: " + err.Error()
		}
	}()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if msg := queryOutcome(target); msg != "" {
				errCh <- msg
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatalf("FlushDue vs PromQL: %s", msg)
	}
}

func TestHandlerQueryUsesLiveHotWithoutSnapshot(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time { return start })
	t.Cleanup(func() { _ = eng.Close() })

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 1, TimestampMs: 0},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(testTenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	cfg := &query.Config{DataDir: dataDir, ExposeSQL: true, RunJobs: true}
	mux.Handle(query.QueryRoutePattern(""), query.Handler(cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	startS := start.Format(time.RFC3339)
	endS := start.Add(time.Hour).Format(time.RFC3339)
	resp := doQueryReq(t, queryURL(srv.URL, testTenant, startS, endS))
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /query status=%d body=%s", resp.StatusCode, body)
	}
	var payload struct {
		Rows []json.RawMessage `json:"rows"`
		SQL  string            `json:"sql"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode: %v body=%s", err, body)
	}
	if len(payload.Rows) != 1 {
		t.Fatalf("GET /query rows=%d want 1 from live hot", len(payload.Rows))
	}
	if hotSnapshotExists(t, dataDir, testTenant) {
		t.Fatal("GET /query must not export hot/current.*")
	}
}

func TestHandlerReplicaCorruptEngineFileOnly(t *testing.T) {
	dataDir := t.TempDir()
	start := time.Unix(1_700_000_000, 0).UTC()
	testparquet.WriteSegmentWithTs(t, filepath.Join(dataDir, testTenant, "tiers", "L0", "seg.parquet"),
		start, "up", 1)
	if err := os.WriteFile(filepath.Join(dataDir, testTenant, "engine.duckdb"), []byte("corrupt-not-a-duckdb-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	cfg := &query.Config{DataDir: dataDir, RunJobs: false}
	mux.Handle(query.QueryRoutePattern(""), query.Handler(cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	startS := start.Format(time.RFC3339)
	endS := start.Add(time.Hour).Format(time.RFC3339)
	resp := doQueryReq(t, queryURL(srv.URL, testTenant, startS, endS))
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("replica GET /query status=%d body=%s (must not open engine.duckdb)", resp.StatusCode, body)
	}
	if !json.Valid(body) {
		t.Fatalf("replica GET /query body not JSON: %s", body)
	}
}
