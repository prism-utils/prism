package lifecycle

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/materialize"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestTickFlushWritesNsBilling5m(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-flushmat1-apps"
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start
	clock := func() time.Time { return now }
	hotWindow := time.Minute

	item := loadNsBillingItem(t)
	eng := engine.New(engine.Config{DataDir: dataDir, HotWindow: hotWindow}, clock)
	t.Cleanup(func() { _ = eng.Close() })
	runner := NewRunner(&Config{
		DataDir:          dataDir,
		SegmentsPerTier:  6,
		MaxSegmentBytes:  1 << 30,
		RetentionDays:    7,
		MaxTier:          8,
		Materializations: materialize.File{Materializations: []materialize.Item{item}},
	}, eng, clock)

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="0",namespace="ns-a"`, Value: 10, TimestampMs: 0},
		{Name: "container_memory_working_set_bytes", Labels: `id="c1",namespace="ns-a"`, Value: 100, TimestampMs: 0},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(tenant, f); err != nil {
		_ = f.Close()
		t.Fatalf("ingest: %v", err)
	}
	_ = f.Close()

	now = start.Add(hotWindow)
	if err := runner.TickFlush(); err != nil {
		t.Fatalf("TickFlush: %v", err)
	}

	matDir := layout.MaterializationDir(dataDir, tenant, "ns_billing_5m")
	files, err := materialize.LiveFiles(matDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 {
		t.Fatalf("flush L0 must write materializations/ns_billing_5m, live files = %d", len(files))
	}
	l0, err := os.ReadDir(layout.TierDir(dataDir, tenant, 0))
	if err != nil {
		t.Fatalf("L0: %v", err)
	}
	if len(l0) != 1 {
		t.Fatalf("want 1 L0 after flush, got %d", len(l0))
	}
	if filepath.Base(files[0]) != l0[0].Name() && filepath.Base(files[0]) != stemParquet(l0[0].Name()) {
		t.Fatalf("mat basename %q should match L0 dest %q", filepath.Base(files[0]), l0[0].Name())
	}
}

func loadNsBillingItem(t *testing.T) materialize.Item {
	t.Helper()
	f, err := materialize.Load(filepath.Join("..", "materialize", "testdata", "ns_billing_5m.yaml"))
	if err != nil {
		t.Fatalf("Load fixture: %v", err)
	}
	if err := f.Validate(); err != nil {
		t.Fatalf("Validate fixture: %v", err)
	}
	if len(f.Materializations) != 1 {
		t.Fatalf("fixture items = %d", len(f.Materializations))
	}
	return f.Materializations[0]
}

func stemParquet(name string) string {
	ext := filepath.Ext(name)
	if ext == ".parquet" {
		return name
	}
	return name[:len(name)-len(ext)] + ".parquet"
}
