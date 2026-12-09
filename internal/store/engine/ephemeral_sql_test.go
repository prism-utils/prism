package engine

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/duckdbmem"
	"github.com/prism-utils/prism/internal/store/testparquet"
	"github.com/stretchr/testify/require"
)

func TestOpenEphemeralSQL_setsTempDirectoryUnderOSTempDir(t *testing.T) {
	t.Parallel()
	db, closer, err := openEphemeralSQL("", 0)
	require.NoError(t, err)
	t.Cleanup(closer)

	var got string
	err = db.QueryRowContext(context.Background(), "SELECT current_setting('temp_directory')").Scan(&got)
	require.NoError(t, err)
	want := filepath.Join(filepath.Clean(os.TempDir()), "duckdb-engine")
	require.Equal(t, want, filepath.Clean(got))
}

func TestOpenEphemeralSQL_appliesConfiguredMemoryLimitAndThreads(t *testing.T) {
	t.Parallel()
	db, closer, err := openEphemeralSQL("64MB", 1)
	require.NoError(t, err)
	t.Cleanup(closer)

	var mem, threads string
	err = db.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&mem)
	require.NoError(t, err)
	err = db.QueryRowContext(context.Background(), "SELECT current_setting('threads')").Scan(&threads)
	require.NoError(t, err)
	require.NotEmpty(t, mem)
	require.Equal(t, "1", threads)

	db2, closer2, err := openEphemeralSQL("256MB", 1)
	require.NoError(t, err)
	t.Cleanup(closer2)
	var mem2 string
	err = db2.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&mem2)
	require.NoError(t, err)
	require.NotEqual(t, mem, mem2, "memory_limit should reflect the configured cap")
	require.NotContains(t, strings.ToLower(mem), "gib", "64MB cap must not inherit host-sized default")
}

func TestOpenEphemeralSQL_unsetMemoryLimitStillCaps(t *testing.T) {
	t.Parallel()
	db, closer, err := openEphemeralSQL("", 0)
	require.NoError(t, err)
	t.Cleanup(closer)
	var mem string
	err = db.QueryRowContext(context.Background(), "SELECT current_setting('memory_limit')").Scan(&mem)
	require.NoError(t, err)
	require.NotEmpty(t, mem)
	// Unset must not be DuckDB's ~80% host RAM (often reported in GiB on this box).
	require.NotContains(t, strings.ToLower(mem), "gib")
}

func TestEngineExtraMemoryLimitIsNotTheEngineBudget(t *testing.T) {
	t.Parallel()
	e := New(Config{DataDir: t.TempDir(), HotWindow: time.Hour, MemoryLimit: "307MB", EphemeralMemoryLimit: "102MB"}, time.Now)
	t.Cleanup(func() { _ = e.Close() })
	require.Equal(t, "102MB", e.extraMemoryLimit())
	e2 := New(Config{DataDir: t.TempDir(), HotWindow: time.Hour, MemoryLimit: "307MB"}, time.Now)
	t.Cleanup(func() { _ = e2.Close() })
	require.Equal(t, "102MB", e2.extraMemoryLimit())
}

func TestConcurrentSnapshotCountDistinctIngestStaysCapped(t *testing.T) {
	if testing.Short() {
		t.Skip("rss pressure test")
	}
	t.Cleanup(func() { duckdbmem.Install(nil) })
	duckdbmem.Install(duckdbmem.NewGate(1))
	start := time.Unix(1700000000, 0).UTC()
	e := New(Config{
		DataDir:              t.TempDir(),
		HotWindow:            time.Hour,
		MemoryLimit:          "64MB",
		EphemeralMemoryLimit: "32MB",
		Threads:              1,
	}, func() time.Time { return start })
	t.Cleanup(func() { _ = e.Close() })

	const nseries = 1500
	rows := make([]testparquet.Row, nseries)
	for i := range rows {
		rows[i] = testparquet.Row{
			Name: "up", Labels: `{"i":"` + strconv.Itoa(i) + `"}`, Value: 1, TimestampMs: 0,
		}
	}
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", rows)
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	_, err = e.Ingest(testTenant, bytes.NewReader(body))
	require.NoError(t, err)

	before := processRSS(t)
	beforeHeap := heapInuseForCap()

	var wg sync.WaitGroup
	errCh := make(chan error, 9)
	for range 3 {
		wg.Add(3)
		go func() {
			defer wg.Done()
			errCh <- e.ExportHotSnapshot(testTenant)
		}()
		go func() {
			defer wg.Done()
			_, err := e.WindowDistinctCount(path)
			errCh <- err
		}()
		go func() {
			defer wg.Done()
			_, err := e.Ingest(testTenant, bytes.NewReader(body))
			errCh <- err
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	after := processRSS(t)
	afterHeap := heapInuseForCap()
	t.Logf("rss_before=%d rss_after=%d heap_before=%d heap_after=%d", before, after, beforeHeap, afterHeap)

	// Unbounded ephemeral DuckDB (~80% host RAM) grows RSS by gigabytes.
	// Capped 64MB instances plus ingest should stay well under 256Mi growth.
	var rssGrow uint64
	if after > before {
		rssGrow = after - before
	}
	const rssGrowCap = 256 * 1024 * 1024
	if rssGrow > rssGrowCap {
		t.Fatalf("process RSS grew by %d (before=%d after=%d), cap %d", rssGrow, before, after, rssGrowCap)
	}
	var heapGrow uint64
	if afterHeap > beforeHeap {
		heapGrow = afterHeap - beforeHeap
	}
	const heapGrowCap = 64 * 1024 * 1024
	if heapGrow > heapGrowCap {
		t.Fatalf("Go heap inuse grew by %d (before=%d after=%d), cap %d", heapGrow, beforeHeap, afterHeap, heapGrowCap)
	}
}

func processRSS(t *testing.T) uint64 {
	t.Helper()
	if runtime.GOOS != "linux" {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.Sys
	}
	b, err := os.ReadFile("/proc/self/status")
	require.NoError(t, err)
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		require.GreaterOrEqual(t, len(fields), 2)
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		require.NoError(t, err)
		return kb * 1024
	}
	t.Fatal("VmRSS missing from /proc/self/status")
	return 0
}

func heapInuseForCap() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapInuse
}
