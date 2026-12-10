package materialize

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/duckdbmem"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestNsBilling5mFixtureSchema(t *testing.T) {
	item := loadNsBillingItem(t)
	dataDir, tenant, dest := billingFixture(t, []testparquet.SegRow{
		cpuRow("ns-a", false, 10, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		cpuRow("ns-a", false, 310, time.Date(2026, 1, 1, 0, 4, 0, 0, time.UTC)),
	})
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC), Items: []Item{item},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	files, err := LiveFiles(layout.MaterializationDir(dataDir, tenant, "ns_billing_5m"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 {
		t.Fatalf("live files = %d, want 1", len(files))
	}
	cols := parquetColumns(t, files[0])
	want := []string{
		"bucket", "namespace",
		"cpu_usage_cores", "memory_working_set_bytes",
		"cpu_request_cores", "memory_request_bytes",
		"pod_running_count", "pvc_request_bytes", "pvc_used_bytes",
		"net_rx_bytes_per_sec", "net_tx_bytes_per_sec",
	}
	if len(cols) != len(want) {
		t.Fatalf("columns = %v, want %v", cols, want)
	}
	for i := range want {
		if cols[i] != want[i] {
			t.Fatalf("columns = %v, want %v", cols, want)
		}
	}
}

func TestNsBilling5mCounterRateIgnoresRootID(t *testing.T) {
	item := loadNsBillingItem(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(4 * time.Minute)
	dataDir, tenant, dest := billingFixture(t, []testparquet.SegRow{
		cpuRow("ns-a", false, 10, t0),
		cpuRow("ns-a", false, 310, t1),
		cpuRow("ns-a", true, 0, t0),
		cpuRow("ns-a", true, 9000, t1),
		{Name: "container_network_receive_bytes_total", Labels: `namespace="ns-a",pod="p1"`, Value: 100, Ts: t0},
		{Name: "container_network_receive_bytes_total", Labels: `namespace="ns-a",pod="p1"`, Value: 400, Ts: t1},
		{Name: "container_network_transmit_bytes_total", Labels: `namespace="ns-a",pod="p1"`, Value: 1000, Ts: t0},
		{Name: "container_network_transmit_bytes_total", Labels: `namespace="ns-a",pod="p1"`, Value: 1600, Ts: t1},
	})
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: t1, Items: []Item{item},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	path := mustLiveMat(t, dataDir, tenant)
	cpu := parquetFloat(t, path, "cpu_usage_cores")
	if math.Abs(cpu-1.0) > 1e-9 {
		t.Fatalf("cpu_usage_cores = %v, want 1 (root id=/ ignored; (310-10)/300)", cpu)
	}
	rx := parquetFloat(t, path, "net_rx_bytes_per_sec")
	if math.Abs(rx-1.0) > 1e-9 {
		t.Fatalf("net_rx_bytes_per_sec = %v, want 1 ((400-100)/300)", rx)
	}
	tx := parquetFloat(t, path, "net_tx_bytes_per_sec")
	if math.Abs(tx-2.0) > 1e-9 {
		t.Fatalf("net_tx_bytes_per_sec = %v, want 2 ((1600-1000)/300)", tx)
	}
}

func TestNsBilling5mIgnoresEmptyContainerCgroups(t *testing.T) {
	item := loadNsBillingItem(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(4 * time.Minute)
	dataDir, tenant, dest := billingFixture(t, []testparquet.SegRow{
		cpuRow("ns-a", false, 10, t0),
		cpuRow("ns-a", false, 310, t1),
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="total",namespace="ns-a"`, Value: 10, Ts: t0},
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="total",namespace="ns-a"`, Value: 9010, Ts: t1},
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="total",container="POD",namespace="ns-a"`, Value: 10, Ts: t0},
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="total",container="POD",namespace="ns-a"`, Value: 9010, Ts: t1},
	})
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: t1, Items: []Item{item},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cpu := parquetFloat(t, mustLiveMat(t, dataDir, tenant), "cpu_usage_cores")
	if math.Abs(cpu-1.0) > 1e-9 {
		t.Fatalf("cpu_usage_cores = %v, want 1 (empty/POD cgroups ignored)", cpu)
	}
}

func TestNsBilling5mIgnoresPerCpuModes(t *testing.T) {
	item := loadNsBillingItem(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(4 * time.Minute)
	dataDir, tenant, dest := billingFixture(t, []testparquet.SegRow{
		cpuRow("ns-a", false, 10, t0),
		cpuRow("ns-a", false, 310, t1),
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="0",container="app",namespace="ns-a"`, Value: 10, Ts: t0},
		{Name: "container_cpu_usage_seconds_total", Labels: `cpu="0",container="app",namespace="ns-a"`, Value: 9010, Ts: t1},
	})
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: t1, Items: []Item{item},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cpu := parquetFloat(t, mustLiveMat(t, dataDir, tenant), "cpu_usage_cores")
	if math.Abs(cpu-1.0) > 1e-9 {
		t.Fatalf("cpu_usage_cores = %v, want 1 (per-cpu modes ignored; only cpu=total)", cpu)
	}
}

func TestNsBilling5mGaugesLastThenSum(t *testing.T) {
	item := loadNsBillingItem(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(4 * time.Minute)
	dataDir, tenant, dest := billingFixture(t, []testparquet.SegRow{
		{Name: "container_memory_working_set_bytes", Labels: `id="c1",container="app",namespace="ns-a"`, Value: 50, Ts: t0},
		{Name: "container_memory_working_set_bytes", Labels: `id="c1",container="app",namespace="ns-a"`, Value: 100, Ts: t1},
		{Name: "container_memory_working_set_bytes", Labels: `id="c2",container="app",namespace="ns-a"`, Value: 40, Ts: t0},
		{Name: "container_memory_working_set_bytes", Labels: `id="c2",container="app",namespace="ns-a"`, Value: 200, Ts: t1},
		{Name: "container_memory_working_set_bytes", Labels: `id="/",namespace="ns-a"`, Value: 9999, Ts: t1},
		{Name: "kube_pod_container_resource_requests", Labels: `resource="cpu",namespace="ns-a",pod="p1"`, Value: 0.1, Ts: t0},
		{Name: "kube_pod_container_resource_requests", Labels: `resource="cpu",namespace="ns-a",pod="p1"`, Value: 0.5, Ts: t1},
		{Name: "kube_pod_container_resource_requests", Labels: `resource="memory",namespace="ns-a",pod="p1"`, Value: 10, Ts: t0},
		{Name: "kube_pod_container_resource_requests", Labels: `resource="memory",namespace="ns-a",pod="p1"`, Value: 256, Ts: t1},
		{Name: "kube_pod_status_phase", Labels: `phase="Running",namespace="ns-a",pod="p1"`, Value: 1, Ts: t1},
		{Name: "kube_pod_status_phase", Labels: `phase="Running",namespace="ns-a",pod="p2"`, Value: 1, Ts: t1},
		{Name: "kube_pod_status_phase", Labels: `phase="Pending",namespace="ns-a",pod="p3"`, Value: 1, Ts: t1},
		{Name: "kube_persistentvolumeclaim_resource_requests_storage_bytes", Labels: `namespace="ns-a",pvc="d1"`, Value: 8, Ts: t0},
		{Name: "kube_persistentvolumeclaim_resource_requests_storage_bytes", Labels: `namespace="ns-a",pvc="d1"`, Value: 80, Ts: t1},
		{Name: "kubelet_volume_stats_used_bytes", Labels: `namespace="ns-a",pvc="d1"`, Value: 3, Ts: t0},
		{Name: "kubelet_volume_stats_used_bytes", Labels: `namespace="ns-a",pvc="d1"`, Value: 30, Ts: t1},
	})
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: t1, Items: []Item{item},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	path := mustLiveMat(t, dataDir, tenant)
	if got := parquetFloat(t, path, "memory_working_set_bytes"); got != 300 {
		t.Fatalf("memory_working_set_bytes = %v, want 300 (last-in-bucket then sum; id=/ ignored)", got)
	}
	if got := parquetFloat(t, path, "cpu_request_cores"); got != 0.5 {
		t.Fatalf("cpu_request_cores = %v, want 0.5 (last, not first)", got)
	}
	if got := parquetFloat(t, path, "memory_request_bytes"); got != 256 {
		t.Fatalf("memory_request_bytes = %v, want 256", got)
	}
	if got := parquetFloat(t, path, "pod_running_count"); got != 2 {
		t.Fatalf("pod_running_count = %v, want 2 (phase=Running series)", got)
	}
	if got := parquetFloat(t, path, "pvc_request_bytes"); got != 80 {
		t.Fatalf("pvc_request_bytes = %v, want 80", got)
	}
	if got := parquetFloat(t, path, "pvc_used_bytes"); got != 30 {
		t.Fatalf("pvc_used_bytes = %v, want 30", got)
	}
}

func TestNsBilling5mDoesNotMatchPodNamespace(t *testing.T) {
	item := loadNsBillingItem(t)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	dataDir, tenant, dest := billingFixture(t, []testparquet.SegRow{
		{Name: "container_memory_working_set_bytes", Labels: `id="c1",container="app",pod_namespace="other"`, Value: 99, Ts: t0},
		{Name: "container_memory_working_set_bytes", Labels: `id="c1",container="app",namespace="ns-a"`, Value: 7, Ts: t0},
	})
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: t0, Items: []Item{item},
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	path := mustLiveMat(t, dataDir, tenant)
	ns := parquetString(t, path, "namespace")
	if ns != "ns-a" {
		t.Fatalf("namespace = %q, want ns-a (pod_namespace must not match)", ns)
	}
	if got := parquetFloat(t, path, "memory_working_set_bytes"); got != 7 {
		t.Fatalf("memory_working_set_bytes = %v, want 7", got)
	}
}

func TestRunBusyWhenEphemeralSlotHeld(t *testing.T) {
	t.Cleanup(func() { duckdbmem.Install(nil) })
	duckdbmem.Install(duckdbmem.NewGate(1))
	held, err := duckdbmem.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(held)

	dataDir, tenant, dest := mergeFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err = Run(ctx, &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest, DestTier: 0, RunJobs: true,
		Now: time.Now().UTC(), Items: []Item{{Name: "last_events", SQL: "SELECT 1 AS x FROM merge_output"}},
	})
	if err == nil {
		t.Fatal("Run must take the extra DuckDB gate and fail when the slot is held")
	}
	if !errors.Is(err, duckdbmem.ErrBusy) {
		t.Fatalf("Run err = %v, want ErrBusy", err)
	}
}

func TestRunWriteFailureLeavesSourceLive(t *testing.T) {
	dataDir, tenant, dest1 := mergeFixture(t)
	ok := Item{Name: "last_events", SQL: "SELECT 1 AS x FROM merge_output"}
	now := time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC)
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest1, DestTier: 0, RunJobs: true, Now: now, Items: []Item{ok},
	}); err != nil {
		t.Fatal(err)
	}
	l1 := filepath.Join(dataDir, tenant, "tiers", "L1")
	dest2 := filepath.Join(l1, "222-bbbbbbbb.parquet")
	testparquet.WriteSegmentWithTs(t, dest2, now, "up", 2)
	broken := Item{Name: "last_events", SQL: "SELECT nosuchcolumn FROM merge_output"}
	if err := Run(context.Background(), &RunConfig{
		DataDir: dataDir, Tenant: tenant, DestPath: dest2, SourcePaths: []string{dest1},
		DestTier: 1, RunJobs: true, Now: now.Add(time.Hour), Items: []Item{broken},
	}); err != nil {
		t.Fatal(err)
	}
	dir := layout.MaterializationDir(dataDir, tenant, "last_events")
	old := filepath.Join(dir, filepath.Base(dest1))
	if _, err := os.Stat(layout.CompactedMarker(old)); err == nil {
		t.Fatal("source mat must stay live when dest write fails (write then compact)")
	}
	files, err := LiveFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || filepath.Base(files[0]) != filepath.Base(dest1) {
		t.Fatalf("live files = %v, want source dest1 still live", files)
	}
}

func loadNsBillingItem(t *testing.T) Item {
	t.Helper()
	f, err := Load(filepath.Join("testdata", "ns_billing_5m.yaml"))
	if err != nil {
		t.Fatalf("Load fixture: %v", err)
	}
	if err := f.Validate(); err != nil {
		t.Fatalf("Validate fixture: %v", err)
	}
	if len(f.Materializations) != 1 || f.Materializations[0].Name != "ns_billing_5m" {
		t.Fatalf("fixture items = %+v", f.Materializations)
	}
	return f.Materializations[0]
}

func billingFixture(t *testing.T, rows []testparquet.SegRow) (dataDir, tenant, dest string) {
	t.Helper()
	dataDir = t.TempDir()
	tenant = "user-matbill01-apps"
	dest = filepath.Join(dataDir, tenant, "tiers", "L0", "111-aaaaaaaa.parquet")
	testparquet.WriteSegmentRows(t, dest, rows)
	return dataDir, tenant, dest
}

func cpuRow(ns string, root bool, value float64, ts time.Time) testparquet.SegRow {
	labels := `cpu="total",container="app",namespace="` + ns + `"`
	if root {
		labels = `id="/",namespace="` + ns + `"`
	}
	return testparquet.SegRow{Name: "container_cpu_usage_seconds_total", Labels: labels, Value: value, Ts: ts}
}

func mustLiveMat(t *testing.T, dataDir, tenant string) string {
	t.Helper()
	files, err := LiveFiles(layout.MaterializationDir(dataDir, tenant, "ns_billing_5m"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 {
		t.Fatalf("live files = %d, want 1", len(files))
	}
	return files[0]
}

func parquetFloat(t *testing.T, path, col string) float64 {
	t.Helper()
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	var v sql.NullFloat64
	q := "SELECT " + col + " FROM read_parquet('" + filepath.ToSlash(path) + "')"
	if err := db.QueryRowContext(context.Background(), q).Scan(&v); err != nil {
		t.Fatal(err)
	}
	if !v.Valid {
		return math.NaN()
	}
	return v.Float64
}

func parquetString(t *testing.T, path, col string) string {
	t.Helper()
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	var s string
	q := "SELECT " + col + " FROM read_parquet('" + filepath.ToSlash(path) + "')"
	if err := db.QueryRowContext(context.Background(), q).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}
