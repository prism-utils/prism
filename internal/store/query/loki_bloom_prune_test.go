package query

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/prism-utils/prism/internal/component"
	"github.com/prism-utils/prism/internal/data"
	encparquet "github.com/prism-utils/prism/internal/encoder/parquet"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestLogsBloomPruneSkipsNegativeFiles(t *testing.T) {
	dataDir := t.TempDir()
	tenant := bloomTenant
	writeBloomLog(t, dataDir, tenant, "hello.parquet", "hello world from api")
	writeBloomLog(t, dataDir, tenant, "disk.parquet", "disk full on sda")
	InvalidateLogsMetaCache("")

	srv := bloomLokiServer(t, dataDir, true)
	status, _ := bloomLokiGet(t, bloomRangeURL(srv.URL, tenant, `{job="prism"} |= "hello"`))
	if status != http.StatusOK {
		t.Fatalf("status=%d want 200", status)
	}
	lastLokiSandbox.mu.Lock()
	openSet := lastLokiSandbox.openSet
	lastLokiSandbox.mu.Unlock()
	if openSet != 1 {
		t.Fatalf("openSet=%d want 1 (negative bloom skipped)", openSet)
	}
}

func TestLogsBloomPruneMissingKeyScans(t *testing.T) {
	dataDir := t.TempDir()
	tenant := bloomTenant
	writeBloomLog(t, dataDir, tenant, "hello.parquet", "hello world from api")
	path := filepath.Join(dataDir, tenant, "logs", "logs-raw", "tiers", "L0", "plain.parquet")
	testparquet.WriteLogsRawFile(t, path, []testparquet.LogRow{
		{Message: "unindexed line", Format: "none"},
	})
	if err := os.Chtimes(path, bloomBase, bloomBase); err != nil {
		t.Fatal(err)
	}
	InvalidateLogsMetaCache("")

	srv := bloomLokiServer(t, dataDir, true)
	status, _ := bloomLokiGet(t, bloomRangeURL(srv.URL, tenant, `{job="prism"} |= "unindexed"`))
	if status != http.StatusOK {
		t.Fatalf("status=%d want 200", status)
	}
	lastLokiSandbox.mu.Lock()
	openSet := lastLokiSandbox.openSet
	lastLokiSandbox.mu.Unlock()
	if openSet < 1 {
		t.Fatalf("openSet=%d want at least the file without bloom keys", openSet)
	}
}

func TestLogsBloomPruneOffOpensAll(t *testing.T) {
	dataDir := t.TempDir()
	tenant := bloomTenant
	writeBloomLog(t, dataDir, tenant, "hello.parquet", "hello world from api")
	writeBloomLog(t, dataDir, tenant, "disk.parquet", "disk full on sda")
	InvalidateLogsMetaCache("")

	srv := bloomLokiServer(t, dataDir, false)
	status, _ := bloomLokiGet(t, bloomRangeURL(srv.URL, tenant, `{job="prism"} |= "hello"`))
	if status != http.StatusOK {
		t.Fatalf("status=%d want 200", status)
	}
	lastLokiSandbox.mu.Lock()
	openSet := lastLokiSandbox.openSet
	lastLokiSandbox.mu.Unlock()
	if openSet != 2 {
		t.Fatalf("openSet=%d want 2 when bloom prune is off", openSet)
	}
}

func TestLogsBloomPruneNeverDropsRegexp(t *testing.T) {
	dataDir := t.TempDir()
	tenant := bloomTenant
	writeBloomLog(t, dataDir, tenant, "hello.parquet", "hello world from api")
	writeBloomLog(t, dataDir, tenant, "disk.parquet", "disk full on sda")
	InvalidateLogsMetaCache("")

	srv := bloomLokiServer(t, dataDir, true)
	status, _ := bloomLokiGet(t, bloomRangeURL(srv.URL, tenant, `{job="prism"} |~ "hel.*"`))
	if status != http.StatusOK {
		t.Fatalf("status=%d want 200", status)
	}
	lastLokiSandbox.mu.Lock()
	openSet := lastLokiSandbox.openSet
	lastLokiSandbox.mu.Unlock()
	if openSet != 2 {
		t.Fatalf("openSet=%d want 2 for regexp filters", openSet)
	}
}

func bloomLokiServer(t *testing.T, dataDir string, prune bool) *httptest.Server {
	t.Helper()
	cfg := &LokiConfig{
		DataDir:        dataDir,
		MaxEntries:     5000,
		Timeout:        30 * time.Second,
		LogsBloomPrune: prune,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := LokiHandler(cfg, logger)
	mux := http.NewServeMux()
	for _, p := range LokiRoutePatterns("") {
		mux.Handle(p, h)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func bloomLokiGet(t *testing.T, u string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, body
}

func writeBloomLog(t *testing.T, dataDir, tenant, name, message string) {
	t.Helper()
	path := filepath.Join(dataDir, tenant, "logs", "logs-raw", "tiers", "L0", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "message", Type: arrow.BinaryTypes.String},
		{Name: "format", Type: arrow.BinaryTypes.String},
	}, nil)
	mb := array.NewStringBuilder(mem)
	fb := array.NewStringBuilder(mem)
	mb.Append(message)
	fb.Append("none")
	cols := []arrow.Array{mb.NewArray(), fb.NewArray()}
	mb.Release()
	fb.Release()
	rec := array.NewRecordBatch(schema, cols, 1)
	for _, c := range cols {
		c.Release()
	}
	batch := data.NewRecordBatch("logs", rec)
	f := encparquet.NewFactory()
	cfg := f.DefaultConfig().(*encparquet.Config)
	enc, err := f.Create(cfg, component.Settings{})
	if err != nil {
		t.Fatal(err)
	}
	block, err := enc.Encode(context.Background(), batch)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, block.Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, bloomBase, bloomBase); err != nil {
		t.Fatal(err)
	}
}
