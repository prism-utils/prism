package lifecycle

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestTickRetentionKeeps30dMatDeletes400dAnd7dRaw(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-matret01-apps"
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)

	l0 := layout.TierDir(dataDir, tenant, 0)
	if err := os.MkdirAll(l0, 0o750); err != nil {
		t.Fatal(err)
	}
	expiredL0 := filepath.Join(l0, "expired.parquet")
	testparquet.WriteSegmentWithTs(t, expiredL0, now.Add(-8*24*time.Hour), "old", 1)

	matDir := layout.MaterializationDir(dataDir, tenant, "ns_billing_5m")
	keep := filepath.Join(matDir, "keep-30d.parquet")
	drop := filepath.Join(matDir, "drop-400d.parquet")
	writeBillingMatBucket(t, keep, now.Add(-30*24*time.Hour), "ns-a")
	writeBillingMatBucket(t, drop, now.Add(-400*24*time.Hour), "ns-a")

	eng := engine.New(engine.Config{DataDir: dataDir}, func() time.Time { return now })
	t.Cleanup(func() { _ = eng.Close() })
	runner := NewRunner(&Config{
		DataDir:       dataDir,
		RetentionDays: 7,
		MaxTier:       8,
	}, eng, func() time.Time { return now })

	if err := runner.TickRetention(); err != nil {
		t.Fatalf("TickRetention: %v", err)
	}
	if _, err := os.Stat(expiredL0); !os.IsNotExist(err) {
		t.Fatalf("7d raw L0 should be deleted, stat err = %v", err)
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("mat bucket 30d ago should be kept: %v", err)
	}
	if _, err := os.Stat(drop); !os.IsNotExist(err) {
		t.Fatalf("mat bucket 400d ago should be deleted, stat err = %v", err)
	}
}

func TestTickRetentionSkipsMatWithoutBucketColumn(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-matret02-apps"
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	dir := layout.MaterializationDir(dataDir, tenant, "last_events")
	path := filepath.Join(dir, "no-bucket.parquet")
	writeMatX(t, path, 7)

	eng := engine.New(engine.Config{DataDir: dataDir}, func() time.Time { return now })
	t.Cleanup(func() { _ = eng.Close() })
	runner := NewRunner(&Config{
		DataDir:       dataDir,
		RetentionDays: 7,
		MaxTier:       8,
	}, eng, func() time.Time { return now })
	if err := runner.TickRetention(); err != nil {
		t.Fatalf("TickRetention: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("last_events without bucket must not be unlinked: %v", err)
	}
}

func TestTickRetentionLeavesCompactedHeldMat(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-matret03-apps"
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	dir := layout.MaterializationDir(dataDir, tenant, "ns_billing_5m")
	held := filepath.Join(dir, "held-400d.parquet")
	writeBillingMatBucket(t, held, now.Add(-400*24*time.Hour), "ns-a")
	if err := os.WriteFile(layout.CompactedMarker(held), []byte("9999999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	eng := engine.New(engine.Config{DataDir: dataDir}, func() time.Time { return now })
	t.Cleanup(func() { _ = eng.Close() })
	runner := NewRunner(&Config{
		DataDir:       dataDir,
		RetentionDays: 7,
		MaxTier:       8,
	}, eng, func() time.Time { return now })
	if err := runner.TickRetention(); err != nil {
		t.Fatalf("TickRetention: %v", err)
	}
	if _, err := os.Stat(held); err != nil {
		t.Fatalf("compacted-held mat must remain until grace purge: %v", err)
	}
}

func TestTickRetentionSkipsUnreadableMat(t *testing.T) {
	dataDir := t.TempDir()
	tenant := "user-matret04-apps"
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	dir := layout.MaterializationDir(dataDir, tenant, "ns_billing_5m")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	garbage := filepath.Join(dir, "garbage.parquet")
	if err := os.WriteFile(garbage, []byte("not parquet"), 0o600); err != nil {
		t.Fatal(err)
	}

	eng := engine.New(engine.Config{DataDir: dataDir}, func() time.Time { return now })
	t.Cleanup(func() { _ = eng.Close() })
	runner := NewRunner(&Config{
		DataDir:       dataDir,
		RetentionDays: 7,
		MaxTier:       8,
	}, eng, func() time.Time { return now })
	if err := runner.TickRetention(); err != nil {
		t.Fatalf("TickRetention: %v", err)
	}
	if _, err := os.Stat(garbage); err != nil {
		t.Fatalf("unreadable mat must be skipped, not unlinked: %v", err)
	}
}

func writeMatX(t *testing.T, path string, x int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	tmp := path + ".tmp"
	q := fmt.Sprintf("COPY (SELECT %d AS x) TO '%s' (FORMAT parquet)", x, filepath.ToSlash(tmp))
	if _, err := db.ExecContext(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func writeBillingMatBucket(t *testing.T, path string, bucket time.Time, ns string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	tmp := path + ".tmp"
	bucketStr := bucket.UTC().Format("2006-01-02 15:04:05")
	q := `
		COPY (
			SELECT CAST('` + bucketStr + `' AS TIMESTAMP) AS bucket, '` + ns + `' AS namespace,
			       1.0 AS cpu_usage_cores, 2.0 AS memory_working_set_bytes,
			       0.5 AS cpu_request_cores, 256.0 AS memory_request_bytes,
			       1 AS pod_running_count, 80.0 AS pvc_request_bytes, 30.0 AS pvc_used_bytes,
			       1.0 AS net_rx_bytes_per_sec, 2.0 AS net_tx_bytes_per_sec
		) TO '` + filepath.ToSlash(tmp) + `' (FORMAT parquet)
	`
	if _, err := db.ExecContext(context.Background(), q); err != nil {
		t.Fatalf("write billing mat: %v", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}
