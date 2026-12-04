package query

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/metricsmeta"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestMetricsFileMetaCacheServesSecondCollectWithoutFileBounds(t *testing.T) {
	InvalidateMetricsMetaCache("")
	dataDir := t.TempDir()
	root := openSetRoot(t, dataDir)
	hotTs := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	writeOpenSetFile(t, filepath.Join(root, "hot", "current.parquet"), hotTs, "up")
	writeOpenSetFile(t, filepath.Join(root, "tiers", "L0", "old.parquet"), hotTs.Add(-time.Hour), "up")
	if err := metricsmeta.SyncManifest(context.Background(), dataDir, openSetTenant); err != nil {
		t.Fatalf("SyncManifest: %v", err)
	}

	var n atomic.Int64
	orig := metricsFileBounds
	t.Cleanup(func() { metricsFileBounds = orig })
	metricsFileBounds = func(ctx context.Context, path string) (int64, int64, bool) {
		n.Add(1)
		return orig(ctx, path)
	}

	if _, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{HotOnly: true}); err != nil {
		t.Fatalf("collect 1: %v", err)
	}
	first := n.Load()
	if _, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{HotOnly: true}); err != nil {
		t.Fatalf("collect 2: %v", err)
	}
	if got := n.Load(); got != first {
		t.Fatalf("second collect FileBounds calls=%d, want %d (hot file unchanged)", got, first)
	}

	writeOpenSetFile(t, filepath.Join(root, "hot", "current.parquet"), hotTs.Add(time.Minute), "up")
	if _, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{HotOnly: true}); err != nil {
		t.Fatalf("collect 3: %v", err)
	}
	if got := n.Load(); got <= first {
		t.Fatalf("replaced hot snapshot FileBounds calls=%d, want > %d", got, first)
	}
	afterReplace := n.Load()
	if _, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{HotOnly: true}); err != nil {
		t.Fatalf("collect 4: %v", err)
	}
	if got := n.Load(); got != afterReplace {
		t.Fatalf("unchanged replaced snapshot FileBounds calls=%d, want %d", got, afterReplace)
	}
}

func TestMetricsFileMetaCacheMissDoesNotReturnEmptySuccess(t *testing.T) {
	InvalidateMetricsMetaCache("")
	dataDir := t.TempDir()
	root := openSetRoot(t, dataDir)
	sample := time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC)
	writeOpenSetFile(t, filepath.Join(root, "tiers", "L0", "keep.parquet"), sample, "up")
	if err := metricsmeta.SyncManifest(context.Background(), dataDir, openSetTenant); err != nil {
		t.Fatalf("SyncManifest: %v", err)
	}
	InvalidateMetricsMetaCache("")
	sources, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{
		Start: sample.Add(-time.Minute),
		End:   sample.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if len(sources) == 0 {
		t.Fatal("cache miss must recompute overlapping L0, not return empty success")
	}
	if !hasPathSuffix(sourcePaths(sources), "/keep.parquet") {
		t.Fatalf("overlapping L0 dropped on cache miss: %v", sourcePaths(sources))
	}
}

func TestMetricsFileMetaCacheInvalidatesOnGenerationBump(t *testing.T) {
	InvalidateMetricsMetaCache("")
	dataDir := t.TempDir()
	root := openSetRoot(t, dataDir)
	tA := time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)
	writeOpenSetFile(t, filepath.Join(root, "tiers", "L0", "a.parquet"), tA, "up")
	if err := metricsmeta.SyncManifest(context.Background(), dataDir, openSetTenant); err != nil {
		t.Fatalf("SyncManifest: %v", err)
	}
	if _, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{}); err != nil {
		t.Fatalf("collect 1: %v", err)
	}
	writeOpenSetFile(t, filepath.Join(root, "tiers", "L0", "b.parquet"), tA.Add(time.Hour), "up")
	if err := metricsmeta.SyncAfterChange(context.Background(), dataDir, openSetTenant); err != nil {
		t.Fatalf("SyncAfterChange: %v", err)
	}
	sources, err := collectMetricsSources(context.Background(), root, &metricsOpenOpts{})
	if err != nil {
		t.Fatalf("collect 2: %v", err)
	}
	if !hasPathSuffix(sourcePaths(sources), "/b.parquet") {
		t.Fatalf("generation bump must surface new L0: %v", sourcePaths(sources))
	}
}

func TestMetricsFileMetaCacheDoesNotKeyHotBoundsOnGenerationAlone(t *testing.T) {
	InvalidateMetricsMetaCache("")
	dataDir := t.TempDir()
	root := openSetRoot(t, dataDir)
	hotTs := time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC)
	hotPath := filepath.Join(root, "hot", "current.parquet")
	testparquet.WriteSegmentRows(t, hotPath, []testparquet.SegRow{
		{Name: "up", Labels: "{}", Value: 1, Ts: hotTs.Add(-10 * time.Minute)},
		{Name: "up", Labels: "{}", Value: 1, Ts: hotTs},
	})
	writeOpenSetFile(t, filepath.Join(root, "tiers", "L0", "older.parquet"), hotTs.Add(-2*time.Hour), "up")
	if err := metricsmeta.SyncManifest(context.Background(), dataDir, openSetTenant); err != nil {
		t.Fatalf("SyncManifest: %v", err)
	}
	opts := &metricsOpenOpts{
		Start:     hotTs.Add(-10 * time.Minute),
		End:       hotTs,
		Now:       hotTs,
		HotWindow: 10 * time.Minute,
	}
	first, err := collectMetricsSources(context.Background(), root, opts)
	if err != nil {
		t.Fatalf("collect 1: %v", err)
	}
	if hasPathSuffix(sourcePaths(first), "/older.parquet") {
		t.Fatalf("auto-hot opened cold file: %v", sourcePaths(first))
	}

	// Snapshot export does not bump .meta_generation. New hot coverage must
	// still be observed so a wide window opens overlapping L0.
	testparquet.WriteSegmentRows(t, hotPath, []testparquet.SegRow{
		{Name: "up", Labels: "{}", Value: 1, Ts: hotTs.Add(-time.Minute)},
		{Name: "up", Labels: "{}", Value: 1, Ts: hotTs},
	})
	if err := os.Chtimes(hotPath, hotTs, hotTs); err != nil {
		t.Fatal(err)
	}
	wide := &metricsOpenOpts{
		Start:     hotTs.Add(-2 * time.Hour),
		End:       hotTs,
		Now:       hotTs,
		HotWindow: 10 * time.Minute,
	}
	second, err := collectMetricsSources(context.Background(), root, wide)
	if err != nil {
		t.Fatalf("collect 2: %v", err)
	}
	paths := sourcePaths(second)
	if !hasPathSuffix(paths, "/older.parquet") {
		t.Fatalf("hot bounds keyed only on generation would skip overlapping L0: %v", paths)
	}
}
