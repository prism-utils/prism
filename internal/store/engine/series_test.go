package engine_test

import (
	"os"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestHotSeriesCountDistinctNotRows(t *testing.T) {
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1},
		{Name: "up", Labels: `{"job":"a"}`, Value: 2, TimestampMs: 2},
		{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 3},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := eng.Ingest("user-6f3a9c2b-apps", f); err != nil {
		t.Fatal(err)
	}
	n, err := eng.HotSeriesCount("user-6f3a9c2b-apps")
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("HotSeriesCount = %d, want 2", n)
	}
}

func TestSeriesCountUnionWindowDoesNotInsert(t *testing.T) {
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	tenant := "user-6f3a9c2b-apps"
	first := testparquet.WriteWindow(t, t.TempDir(), "a.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1},
	})
	fa, err := os.Open(first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(tenant, fa); err != nil {
		t.Fatal(err)
	}
	_ = fa.Close()

	second := testparquet.WriteWindow(t, t.TempDir(), "b.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 2},
	})
	raw, err := os.ReadFile(second)
	if err != nil {
		t.Fatal(err)
	}
	n, err := eng.SeriesCountUnionWindow(tenant, raw)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("union = %d, want 2", n)
	}
	rows, err := eng.HotRowCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("peek must not insert: hot rows = %d", rows)
	}
}
