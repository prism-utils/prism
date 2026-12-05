package query

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestSkipQuerySnapshotSkipsFreshExport(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-skip-snap-1"
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time {
		return time.Unix(1700000000, 0).UTC()
	})
	t.Cleanup(func() { _ = eng.Close() })
	seedTenantMetricsForSnap(t, eng, dataDir, tenant)

	var exports atomic.Int64
	orig := exportHotSnapshot
	exportHotSnapshot = func(e *engine.Engine, ns string) error {
		if ns == tenant {
			exports.Add(1)
		}
		return orig(e, ns)
	}
	t.Cleanup(func() { exportHotSnapshot = orig })

	snap := filepath.Join(dataDir, tenant, "hot", "current.parquet")
	now := time.Now()
	if err := os.Chtimes(snap, now, now); err != nil {
		t.Fatal(err)
	}

	srv := bindSQLServer(t, dataDir, eng, func(c *SQLConfig) {
		c.RunJobs = true
		c.SkipQuerySnapshot = true
		c.HotSnapshotAge = 15 * time.Second
	})
	code, _ := bindExecSQL(t, srv, tenant, "SELECT 1")
	if code != 200 {
		t.Fatalf("status=%d want 200", code)
	}
	if n := exports.Load(); n != 0 {
		t.Fatalf("exports=%d want 0 when snapshot mtime is within HotSnapshotAge", n)
	}
}

func TestSkipQuerySnapshotFalseAlwaysExports(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-skip-snap-2"
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: time.Hour}, func() time.Time {
		return time.Unix(1700000000, 0).UTC()
	})
	t.Cleanup(func() { _ = eng.Close() })
	seedTenantMetricsForSnap(t, eng, dataDir, tenant)

	var exports atomic.Int64
	orig := exportHotSnapshot
	exportHotSnapshot = func(e *engine.Engine, ns string) error {
		if ns == tenant {
			exports.Add(1)
		}
		return orig(e, ns)
	}
	t.Cleanup(func() { exportHotSnapshot = orig })

	srv := bindSQLServer(t, dataDir, eng, func(c *SQLConfig) {
		c.RunJobs = true
		c.SkipQuerySnapshot = false
	})
	code, _ := bindExecSQL(t, srv, tenant, "SELECT 1")
	if code != 200 {
		t.Fatalf("status=%d want 200", code)
	}
	if n := exports.Load(); n == 0 {
		t.Fatal("expected ExportHotSnapshot when SkipQuerySnapshot is false")
	}
}

func seedTenantMetricsForSnap(t *testing.T, eng *engine.Engine, dataDir, tenant string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dataDir, tenant), 0o750); err != nil {
		t.Fatal(err)
	}
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 1, TimestampMs: 1},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := eng.Ingest(tenant, f); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if err := eng.ExportHotSnapshot(tenant); err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}
}
