package engine_test

import (
	"os"
	"runtime"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
)

func heapInuse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapInuse
}

// TestAdminHotCopySeriesHeap profiles HotSeriesCount against a copy of the
// admin writer engine.duckdb. Skip unless PRISM_OOM_HOT_DIR is the parent of
// user-fknjdouh-apps/. Used for the 1.0.31 OOM RCA; not CI.
func TestAdminHotCopySeriesHeap(t *testing.T) {
	dir := os.Getenv("PRISM_OOM_HOT_DIR")
	if dir == "" {
		t.Skip("PRISM_OOM_HOT_DIR unset")
	}
	tenant := "user-fknjdouh-apps"
	eng := engine.New(engine.Config{DataDir: dir, HotWindow: time.Hour, MemoryLimit: "307MB"}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })

	before := heapInuse()
	n, err := eng.HotSeriesCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	afterCount := heapInuse()
	afterCache := heapInuse()
	t.Logf("hot_series=%d heap_before=%d after_count=%d (+%d) after_recount=%d (+%d)",
		n, before, afterCount, int64(afterCount)-int64(before), afterCache, int64(afterCache)-int64(before))
	if err := pprof.Lookup("heap").WriteTo(os.Stderr, 1); err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Skip("no hot_current in copy (point PRISM_OOM_HOT_DIR at a tenant with engine.duckdb)")
	}
	if n < 100000 {
		t.Fatalf("admin hot series = %d, want ~125k (copy stale?)", n)
	}
}
