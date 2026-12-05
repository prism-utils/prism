package metricsmeta

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestCarryLabelIndexRestampsCurrentIndex(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-carry-9a1c"
	path := filepath.Join(dataDir, tenant, "tiers", "L0", "seg.parquet")
	testparquet.WriteSegmentRows(t, path, []testparquet.SegRow{
		{Name: "up", Labels: `job="api"`, Value: 1, Ts: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
	})
	if err := Bump(dataDir, tenant); err != nil {
		t.Fatal(err)
	}
	idx, err := EnsureLabelIndex(t.Context(), dataDir, "", tenant)
	if err != nil {
		t.Fatalf("EnsureLabelIndex: %v", err)
	}
	if len(idx.Series) != 1 {
		t.Fatalf("series=%d want 1", len(idx.Series))
	}
	from := idx.Generation
	if err := Bump(dataDir, tenant); err != nil {
		t.Fatal(err)
	}
	if err := CarryLabelIndex(dataDir, tenant, from); err != nil {
		t.Fatalf("CarryLabelIndex: %v", err)
	}
	got, err := ReadLabelIndex(dataDir, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if got.Generation != from+1 {
		t.Fatalf("generation=%d want %d", got.Generation, from+1)
	}
	if len(got.Series) != 1 || got.Series[0].Name != "up" {
		t.Fatalf("carry must keep series, got %#v", got.Series)
	}
}

func TestCarryLabelIndexSkipsStaleIndex(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-carry-stale-2b"
	if err := CarryLabelIndex(dataDir, tenant, 3); err != nil {
		t.Fatalf("CarryLabelIndex empty: %v", err)
	}
	got, err := ReadLabelIndex(dataDir, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if got.Generation != 0 || got.Series != nil {
		t.Fatalf("stale/missing index must stay empty, got %#v", got)
	}
}
