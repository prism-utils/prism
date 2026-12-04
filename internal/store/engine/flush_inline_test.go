package engine

import (
	"testing"
	"time"
)

func TestIngestSkipInlineFlushDoesNotFlushOverdue(t *testing.T) {
	start := time.Unix(1700000000, 0).UTC()
	dataDir := t.TempDir()
	clk := start
	e := New(Config{
		DataDir:         dataDir,
		HotWindow:       time.Minute,
		SkipInlineFlush: true,
	}, func() time.Time { return clk })
	t.Cleanup(func() { _ = e.Close() })

	ingestOneWindow(t, e, testTenant)
	clk = start.Add(time.Minute)
	ingestOneWindow(t, e, testTenant)

	segs, err := ListL0(dataDir, testTenant)
	if err != nil {
		t.Fatalf("list L0: %v", err)
	}
	if len(segs) != 0 {
		t.Fatalf("SkipInlineFlush flushed L0 on ingest: %v", segs)
	}
	if c, _ := e.HotRowCount(testTenant); c != 2 {
		t.Fatalf("hot rows = %d, want 2 (both windows still in hot)", c)
	}
}

func TestIngestInlineFlushRunsWhenUnset(t *testing.T) {
	start := time.Unix(1700000000, 0).UTC()
	dataDir := t.TempDir()
	clk := start
	e := New(Config{DataDir: dataDir, HotWindow: time.Minute}, func() time.Time { return clk })
	t.Cleanup(func() { _ = e.Close() })

	ingestOneWindow(t, e, testTenant)
	clk = start.Add(time.Minute)
	ingestOneWindow(t, e, testTenant)

	segs, err := ListL0(dataDir, testTenant)
	if err != nil {
		t.Fatalf("list L0: %v", err)
	}
	if len(segs) != 1 {
		t.Fatalf("unset SkipInlineFlush: L0 segments = %d, want 1", len(segs))
	}
	if c, _ := e.HotRowCount(testTenant); c != 1 {
		t.Fatalf("hot rows after inline flush+insert = %d, want 1", c)
	}
}
