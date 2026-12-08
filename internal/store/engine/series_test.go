package engine_test

import (
	"bytes"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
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

func TestHotSeriesCountSingleflightDoesNotOverlap(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, clock)
	t.Cleanup(func() { _ = eng.Close() })
	var logBuf strings.Builder
	eng.SetLogger(slog.New(slog.NewTextHandler(&logBuf, nil)))
	tenant := "user-6f3a9c2b-apps"
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1},
	})
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(tenant, f); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	if _, err := eng.HotSeriesCount(tenant); err != nil {
		t.Fatal(err)
	}
	now = now.Add(31 * time.Second)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := eng.HotSeriesCount(tenant)
			errCh <- err
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	logs := logBuf.String()
	if n := strings.Count(logs, "hot series count refresh"); n != 2 {
		t.Fatalf("refresh count = %d, want 2 (seed + one shared after TTL):\n%s", n, logs)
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

func TestHotSeriesCountInvalidatesOnFlush(t *testing.T) {
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Millisecond}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	tenant := "user-6f3a9c2b-apps"
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 1},
	})
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(tenant, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	n, err := eng.HotSeriesCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
	eng.InvalidateSeriesCache(tenant)
	n, err = eng.HotSeriesCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("reload after invalidate = %d, want 1 (hot still has the series until flush)", n)
	}
}

func TestFilterWindowToSeriesLimitDropsNewWhenRemainingZero(t *testing.T) {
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

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"a"}`, Value: 2, TimestampMs: 2},
		{Name: "up", Labels: `{"job":"b"}`, Value: 1, TimestampMs: 3},
	})
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	out, err := eng.FilterWindowToSeriesLimit(tenant, raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	kept, err := eng.WindowSeriesKeys(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(kept) != 1 {
		t.Fatalf("filtered keys = %d, want 1 (known series only)", len(kept))
	}
}

func TestWindowSeriesKeysDoesNotScanHot(t *testing.T) {
	eng := engine.New(engine.Config{DataDir: t.TempDir(), HotWindow: time.Hour}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	tenant := "user-6f3a9c2b-apps"
	var hotRows []testparquet.Row
	for i := 0; i < 200; i++ {
		hotRows = append(hotRows, testparquet.Row{
			Name: "up", Labels: `{"job":"` + strconv.Itoa(i) + `"}`, Value: 1, TimestampMs: int64(i),
		})
	}
	hot := testparquet.WriteWindow(t, t.TempDir(), "hot.parquet", hotRows)
	hf, err := os.Open(hot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Ingest(tenant, hf); err != nil {
		t.Fatal(err)
	}
	_ = hf.Close()

	win := testparquet.WriteWindow(t, t.TempDir(), "win.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"new"}`, Value: 1, TimestampMs: 999},
	})
	raw, err := os.ReadFile(win)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := eng.WindowSeriesKeys(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 {
		t.Fatalf("window keys = %d, want 1 (must not include hot)", len(keys))
	}
}

func BenchmarkWindowSeriesKeysVsUnion(b *testing.B) {
	eng := engine.New(engine.Config{DataDir: b.TempDir(), HotWindow: time.Hour}, time.Now)
	b.Cleanup(func() { _ = eng.Close() })
	tenant := "user-6f3a9c2b-apps"
	var hotRows []testparquet.Row
	for i := 0; i < 1500; i++ {
		hotRows = append(hotRows, testparquet.Row{
			Name: "up", Labels: `{"job":"` + strconv.Itoa(i) + `"}`, Value: 1, TimestampMs: int64(i),
		})
	}
	hot := testparquet.WriteWindow(b, b.TempDir(), "hot.parquet", hotRows)
	hf, err := os.Open(hot)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := eng.Ingest(tenant, hf); err != nil {
		b.Fatal(err)
	}
	_ = hf.Close()
	win := testparquet.WriteWindow(b, b.TempDir(), "win.parquet", []testparquet.Row{
		{Name: "up", Labels: `{"job":"new"}`, Value: 1, TimestampMs: 9999},
	})
	raw, err := os.ReadFile(win)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("window_only", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := eng.WindowSeriesKeys(raw); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("union_hot", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := eng.SeriesCountUnionWindow(tenant, raw); err != nil {
				b.Fatal(err)
			}
		}
	})
}
