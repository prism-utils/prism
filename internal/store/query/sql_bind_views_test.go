package query

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

const bindTenant = "user-bindviews-1a2b"

func TestParseSandboxBindAlertEventsOnly(t *testing.T) {
	b, ok := parseSandboxBind("SELECT * FROM alert_events", nil)
	if !ok || b.all || !b.alertEvents || b.logs || b.metrics || len(b.mats) != 0 {
		t.Fatalf("bind=%+v ok=%v want alert_events only", b, ok)
	}
}

func TestParseSandboxBindMatOnly(t *testing.T) {
	b, ok := parseSandboxBind("SELECT x FROM mat_last_events", []string{"last_events"})
	if !ok || b.all || b.alertEvents || b.logs || b.metrics {
		t.Fatalf("bind=%+v ok=%v want mat only", b, ok)
	}
	if len(b.mats) != 1 || b.mats[0] != "last_events" {
		t.Fatalf("mats=%v want [last_events]", b.mats)
	}
}

func TestParseSandboxBindLogsRawIsLogs(t *testing.T) {
	b, ok := parseSandboxBind("SELECT message FROM logs_raw", nil)
	if !ok || b.all || !b.logs || b.metrics || b.alertEvents {
		t.Fatalf("bind=%+v ok=%v want logs", b, ok)
	}
}

func TestParseSandboxBindCommaFromList(t *testing.T) {
	b, ok := parseSandboxBind("SELECT * FROM alert_events, logs", nil)
	if !ok || b.all || !b.alertEvents || !b.logs || b.metrics {
		t.Fatalf("bind=%+v ok=%v want alert_events+logs", b, ok)
	}
}

func TestParseSandboxBindUnsureBindsAll(t *testing.T) {
	cases := []string{
		"SELECT 1",
		"SELECT * FROM mystery_table",
		"SELECT * FROM alert_events JOIN mystery ON true",
		"SELECT * FROM alert_events, mystery",
	}
	for _, sqlText := range cases {
		b, ok := parseSandboxBind(sqlText, nil)
		if ok || !b.all {
			t.Errorf("%q: bind=%+v ok=%v want unsure/all", sqlText, b, ok)
		}
	}
}

func TestParseSandboxBindIgnoresStringLiterals(t *testing.T) {
	b, ok := parseSandboxBind("SELECT 'metrics' FROM alert_events", nil)
	if !ok || b.all || !b.alertEvents || b.metrics || b.logs {
		t.Fatalf("bind=%+v ok=%v want alert_events only", b, ok)
	}
}

func TestSQLAlertEventsDoesNotListLogParquet(t *testing.T) {
	dataDir, eng := bindSQLFixture(t)
	landBindLogs(t, dataDir)
	var listed atomic.Int64
	orig := listLogSegments
	listLogSegments = func(root, cold string) ([]logFileMeta, error) {
		if strings.Contains(root, bindTenant) {
			listed.Add(1)
		}
		return orig(root, cold)
	}
	t.Cleanup(func() { listLogSegments = orig })

	srv := bindSQLServer(t, dataDir, eng, nil)
	code, _ := bindExecSQL(t, srv, bindTenant, "SELECT * FROM alert_events")
	if code != http.StatusOK {
		t.Fatalf("status=%d want 200", code)
	}
	if n := listed.Load(); n != 0 {
		t.Fatalf("listed log segments %d times, want 0", n)
	}
}

func TestSQLMatViewDoesNotListLogParquet(t *testing.T) {
	dataDir, eng := bindSQLFixture(t)
	landBindLogs(t, dataDir)
	matDir := layout.MaterializationDir(dataDir, bindTenant, "last_events")
	writeBindMatX(t, filepath.Join(matDir, "1-aaaaaaaa.parquet"), 7)

	var listed atomic.Int64
	orig := listLogSegments
	listLogSegments = func(root, cold string) ([]logFileMeta, error) {
		if strings.Contains(root, bindTenant) {
			listed.Add(1)
		}
		return orig(root, cold)
	}
	t.Cleanup(func() { listLogSegments = orig })

	srv := bindSQLServer(t, dataDir, eng, func(c *SQLConfig) {
		c.MaterializationNames = []string{"last_events"}
		c.RunJobs = false
	})
	code, out := bindExecSQL(t, srv, bindTenant, "SELECT x FROM mat_last_events")
	if code != http.StatusOK {
		t.Fatalf("status=%d want 200", code)
	}
	if out.RowCount != 1 {
		t.Fatalf("row_count=%d want 1", out.RowCount)
	}
	if n := listed.Load(); n != 0 {
		t.Fatalf("listed log segments %d times, want 0", n)
	}
}

func TestSQLLogsQueryStillListsLogParquet(t *testing.T) {
	dataDir, eng := bindSQLFixture(t)
	landBindLogs(t, dataDir)
	var listed atomic.Int64
	orig := listLogSegments
	listLogSegments = func(root, cold string) ([]logFileMeta, error) {
		if strings.Contains(root, bindTenant) {
			listed.Add(1)
		}
		return orig(root, cold)
	}
	t.Cleanup(func() { listLogSegments = orig })

	srv := bindSQLServer(t, dataDir, eng, nil)
	code, _ := bindExecSQL(t, srv, bindTenant, "SELECT message FROM logs")
	if code != http.StatusOK {
		t.Fatalf("status=%d want 200", code)
	}
	if n := listed.Load(); n == 0 {
		t.Fatal("logs query must list log segments")
	}
}

func bindSQLFixture(t *testing.T) (string, *engine.Engine) {
	t.Helper()
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, bindTenant), 0o750); err != nil {
		t.Fatal(err)
	}
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, nil)
	t.Cleanup(func() { _ = eng.Close() })
	return dataDir, eng
}

func landBindLogs(t *testing.T, dataDir string) {
	t.Helper()
	path := filepath.Join(dataDir, bindTenant, "logs", "logs-raw", "tiers", "L0", "w.parquet")
	testparquet.WriteLogsRawFile(t, path, []testparquet.LogRow{
		{Message: "disk full", Format: "none"},
	})
}

func bindSQLServer(t *testing.T, dataDir string, eng *engine.Engine, opt func(*SQLConfig)) *httptest.Server {
	t.Helper()
	cfg := &SQLConfig{
		DataDir:      dataDir,
		MaxRows:      1000,
		Timeout:      30 * time.Second,
		MaxBodyBytes: DefaultSQLMaxBodyBytes,
		RunJobs:      false,
	}
	if opt != nil {
		opt(cfg)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.Handle(SQLRoutePattern(""), SQLHandler(cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func bindExecSQL(t *testing.T, srv *httptest.Server, tenant, sqlText string) (int, SQLResponse) {
	t.Helper()
	body, err := json.Marshal(SQLRequest{SQL: sqlText})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/"+tenant+"/sql", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	var out SQLResponse
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &out)
	}
	return resp.StatusCode, out
}

func writeBindMatX(t *testing.T, path string, x int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	tmp := path + ".tmp"
	q := fmt.Sprintf("COPY (SELECT %d AS x) TO '%s' (FORMAT parquet)", x, filepath.ToSlash(tmp))
	if _, err := db.ExecContext(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}
