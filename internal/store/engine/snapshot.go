package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prism-utils/prism/internal/store/segformat"
	storetenant "github.com/prism-utils/prism/internal/store/tenant"
)

const (
	hotDirName          = "hot"
	hotSnapshotParquet  = "current.parquet"
	hotSnapshotDuckDB   = "current.duckdb"
	legacyImportMarker  = ".legacy-import-done"
	legacyMetricsRawDir = "metrics-raw"
)

var legacyIngestNanosRe = regexp.MustCompile(`^metrics-raw-(\d+)-`)

// exportBarrier parks after any tenant lock is released and before snapshot
// COPY/ATTACH. Nil in production.
var exportBarrier func()

// ExportHotSnapshot writes hot/current.parquet for one tenant. Concurrent calls
// for the same tenant share one export instead of running overlapping exports
// against the same tenant database, so a dashboard firing many queries at once
// costs a single export. A caller that joins an export already in flight can
// miss rows ingested after that export began, which widens its freshness window
// by at most one export duration — far inside the snapshot ticker's bound.
func (e *Engine) ExportHotSnapshot(tenant string) error {
	e.beginExport(tenant)
	defer e.endExport(tenant)
	_, err, _ := e.exportGroup.Do(tenant, func() (any, error) {
		return nil, e.exportHotSnapshot(tenant)
	})
	return err
}

// ExportHotSnapshotIfStale is the query-path export: it is a no-op when this
// process already wrote a snapshot for tenant within HotSnapshotReuse. The
// ticker still calls ExportHotSnapshot so the published file keeps moving.
func (e *Engine) ExportHotSnapshotIfStale(tenant string) error {
	if e.snapshotFresh(tenant) {
		return nil
	}
	return e.ExportHotSnapshot(tenant)
}

func (e *Engine) snapshotFresh(tenant string) bool {
	if e.cfg.HotSnapshotReuse <= 0 {
		return false
	}
	v, ok := e.lastHotExport.Load(tenant)
	if !ok {
		return false
	}
	last, ok := v.(time.Time)
	if !ok {
		return false
	}
	age := e.clock().Sub(last)
	return age >= 0 && age < e.cfg.HotSnapshotReuse
}

func (e *Engine) beginExport(tenant string) {
	v, _ := e.exporting.LoadOrStore(tenant, &atomic.Int32{})
	v.(*atomic.Int32).Add(1)
}

func (e *Engine) endExport(tenant string) {
	if v, ok := e.exporting.Load(tenant); ok {
		v.(*atomic.Int32).Add(-1)
	}
}

func (e *Engine) snapshotInFlight(tenant string) bool {
	v, ok := e.exporting.Load(tenant)
	return ok && v.(*atomic.Int32).Load() > 0
}

// SnapshotInFlight reports a hot snapshot COPY in progress for tenant.
func (e *Engine) SnapshotInFlight(tenant string) bool {
	return e.snapshotInFlight(tenant)
}

// ExportHotSnapshots writes hot/current.parquet for every tenant with data on disk.
// Per-tenant failures are logged and skipped so one bad tenant cannot block others.
func (e *Engine) ExportHotSnapshots() error {
	tenants, err := listDataTenants(e.cfg.DataDir)
	if err != nil {
		return err
	}
	for _, tenant := range tenants {
		if err := e.ExportHotSnapshot(tenant); err != nil {
			e.log.Error("hot snapshot tenant", "tenant", tenant, "err", err)
		}
	}
	return nil
}

func (e *Engine) exportHotSnapshot(tenant string) error {
	if !storetenant.TenantAllowed(tenant) {
		return fmt.Errorf("engine: invalid tenant %q", tenant)
	}
	te, err := e.open(tenant)
	if err != nil {
		return err
	}
	hotDir := filepath.Join(e.cfg.DataDir, tenant, hotDirName)
	if err := os.MkdirAll(hotDir, 0o750); err != nil {
		return err
	}
	selectSQL := hotSnapshotSelectSQL()
	snap := te.snap
	if b := exportBarrier; b != nil {
		b()
	}

	format := e.cfg.HotSegmentFormat
	if format == "" {
		format = segformat.Parquet
	}
	switch format {
	case segformat.DuckDB:
		final := filepath.Join(hotDir, hotSnapshotDuckDB)
		if err := segformat.AtomicExportDuckDB(snap, selectSQL, final, e.cfg.DuckDBStorageVersion, segformat.MetricsTable); err != nil {
			return fmt.Errorf("engine: hot snapshot duckdb: %w", err)
		}
		_ = os.Remove(filepath.Join(hotDir, hotSnapshotParquet))
	default:
		final := filepath.Join(hotDir, hotSnapshotParquet)
		if err := atomicCopyTo(snap, selectSQL, final, e.cfg.RowGroupSize); err != nil {
			return fmt.Errorf("engine: hot snapshot copy: %w", err)
		}
		_ = os.Remove(filepath.Join(hotDir, hotSnapshotDuckDB))
		_ = os.Remove(filepath.Join(hotDir, hotSnapshotDuckDB+".wal"))
	}
	e.lastHotExport.Store(tenant, e.clock())
	return nil
}

func hotSnapshotSelectSQL() string {
	// DuckDB names this catalog `engine` from engine.duckdb. ATTACH of the
	// export dest would otherwise let unqualified hot_current bind there.
	return fmt.Sprintf("SELECT * FROM engine.%s ORDER BY ts", hotCurrentTable)
}

func (e *Engine) importLegacyMetricsRaw(tenant string) error {
	if !storetenant.TenantAllowed(tenant) {
		return fmt.Errorf("engine: invalid tenant %q", tenant)
	}
	marker := filepath.Join(e.cfg.DataDir, tenant, legacyImportMarker)
	if _, err := os.Stat(marker); err == nil {
		return nil
	}

	legacyDir := filepath.Join(e.cfg.DataDir, tenant, legacyMetricsRawDir)
	entries, err := os.ReadDir(legacyDir)
	if err != nil {
		if os.IsNotExist(err) {
			return e.writeLegacyImportMarker(tenant)
		}
		return err
	}

	te, err := openTenant(e.cfg.DataDir, tenant, e.cfg)
	if err != nil {
		return err
	}
	defer closeTenantDB(te)
	l0Dir := tierDir(e.cfg.DataDir, tenant, 0)
	if err := os.MkdirAll(l0Dir, 0o750); err != nil {
		return err
	}

	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".parquet" {
			continue
		}
		if ent.Name() == "_seed.parquet" || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		nanos, ok := legacyIngestNanosFromName(ent.Name())
		if !ok {
			continue
		}
		src := filepath.Join(legacyDir, ent.Name())
		final := filepath.Join(l0Dir, fmt.Sprintf("legacy-%d.parquet", nanos))
		if _, err := os.Stat(final); err == nil {
			continue
		}
		ts := time.Unix(0, nanos).UTC()
		selectSQL := fmt.Sprintf(
			`SELECT "__name__", labels, value, timestamp_ms, CAST(? AS TIMESTAMP) AS ts FROM read_parquet('%s')`,
			escapePath(src),
		)
		if err := atomicCopyTo(te.db, selectSQL, final, e.cfg.RowGroupSize, ts); err != nil {
			return fmt.Errorf("engine: legacy import %s: %w", ent.Name(), err)
		}
	}

	return e.writeLegacyImportMarker(tenant)
}

func (e *Engine) writeLegacyImportMarker(tenant string) error {
	marker := filepath.Join(e.cfg.DataDir, tenant, legacyImportMarker)
	//nolint:gosec // G306: 0640 is the store's intentional group-readable marker permission.
	return os.WriteFile(marker, []byte("done\n"), 0o640)
}

func legacyIngestNanosFromName(name string) (int64, bool) {
	m := legacyIngestNanosRe.FindStringSubmatch(name)
	if len(m) != 2 {
		return 0, false
	}
	var nanos int64
	if _, err := fmt.Sscanf(m[1], "%d", &nanos); err != nil {
		return 0, false
	}
	return nanos, nanos > 0
}

func listDataTenants(dataDir string) ([]string, error) {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var tenants []string
	for _, e := range entries {
		if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			tenants = append(tenants, e.Name())
		}
	}
	sort.Strings(tenants)
	return tenants, nil
}
