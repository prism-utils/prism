package engine

import (
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestHotSeriesCountUsesStaleDuringSnapshot(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	eng := New(Config{DataDir: t.TempDir(), HotWindow: time.Hour}, clock)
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
	n, err := eng.HotSeriesCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
	now = now.Add(31 * time.Second)
	eng.exporting.Store(tenant, struct{}{})
	n, err = eng.HotSeriesCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("stale during snapshot = %d, want 1", n)
	}
	if c := strings.Count(logBuf.String(), "hot series count refresh"); c != 1 {
		t.Fatalf("refresh count = %d, want 1 (stale during snapshot):\n%s", c, logBuf.String())
	}
	eng.exporting.Delete(tenant)
	n, err = eng.HotSeriesCount(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("after snapshot = %d, want 1", n)
	}
	if c := strings.Count(logBuf.String(), "hot series count refresh"); c != 2 {
		t.Fatalf("refresh count = %d, want 2 after snapshot:\n%s", c, logBuf.String())
	}
}
