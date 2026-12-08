package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/duckdbmem"
)

const extraDuckDBWait = 15 * time.Second

func (e *Engine) extraMemoryLimit() string {
	if e.cfg.EphemeralMemoryLimit != "" {
		return e.cfg.EphemeralMemoryLimit
	}
	_, eph := duckdbmem.SplitBudget(e.cfg.MemoryLimit, "")
	return eph
}

const seriesCacheTTL = 30 * time.Second

func seriesKey(name, labels string) string {
	return name + "\x1f" + labels
}

// HotSeriesCount returns distinct (__name__, labels) pairs in hot_current.
// The COUNT DISTINCT is cached per tenant (TTL or flush); it never retains
// the key set on the Go heap. Concurrent callers share one refresh
// (singleflight); a cache hit does not query DuckDB.
func (e *Engine) HotSeriesCount(tenant string) (int64, error) {
	if n, ok := e.cachedSeriesCount(tenant); ok {
		return n, nil
	}
	// Snapshot COPY uses a second DuckDB instance (te.snap). A COUNT DISTINCT
	// on te.db at the same time doubles the 307MB budget (~614Mi RSS).
	if e.snapshotInFlight(tenant) {
		if n, ok := e.staleSeriesCount(tenant); ok {
			return n, nil
		}
	}
	v, err, _ := e.seriesCountGroup.Do(tenant, func() (any, error) {
		if n, ok := e.cachedSeriesCount(tenant); ok {
			return n, nil
		}
		if e.snapshotInFlight(tenant) {
			if n, ok := e.staleSeriesCount(tenant); ok {
				return n, nil
			}
		}
		start := e.clock()
		n, err := e.hotSeriesCountUncached(tenant)
		if err != nil {
			return int64(0), err
		}
		e.seriesMu.Lock()
		e.seriesByTenant[tenant] = &cachedSeries{count: n, loaded: e.clock()}
		e.seriesMu.Unlock()
		e.log.Info("hot series count refresh",
			"ns", tenant, "count", n, "duration_ms", e.clock().Sub(start).Milliseconds())
		return n, nil
	})
	if err != nil {
		return 0, err
	}
	return v.(int64), nil
}

func (e *Engine) cachedSeriesCount(tenant string) (int64, bool) {
	e.seriesMu.Lock()
	defer e.seriesMu.Unlock()
	cached := e.seriesByTenant[tenant]
	if cached != nil && e.clock().Sub(cached.loaded) < seriesCacheTTL {
		return cached.count, true
	}
	return 0, false
}

func (e *Engine) staleSeriesCount(tenant string) (int64, bool) {
	e.seriesMu.Lock()
	defer e.seriesMu.Unlock()
	cached := e.seriesByTenant[tenant]
	if cached == nil {
		return 0, false
	}
	return cached.count, true
}

// NoteSeriesCount adds n newly admitted series to the cached count.
func (e *Engine) NoteSeriesCount(tenant string, n int64) {
	if n == 0 {
		return
	}
	e.seriesMu.Lock()
	defer e.seriesMu.Unlock()
	cached := e.seriesByTenant[tenant]
	if cached == nil {
		cached = &cachedSeries{loaded: e.clock()}
		e.seriesByTenant[tenant] = cached
	}
	cached.count += n
}

// InvalidateSeriesCache drops the tenant count cache (flush/merge emptied hot).
func (e *Engine) InvalidateSeriesCache(tenant string) {
	e.seriesMu.Lock()
	delete(e.seriesByTenant, tenant)
	e.seriesMu.Unlock()
}

func (e *Engine) hotSeriesCountUncached(tenant string) (int64, error) {
	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	//nolint:gosec // G201: hot table name is a package const.
	q := fmt.Sprintf(`SELECT COUNT(*) FROM (SELECT DISTINCT "__name__", labels FROM %s)`, hotCurrentTable)
	var n int64
	err = te.db.QueryRowContext(context.Background(), q).Scan(&n)
	if tableMissing(errString(err)) {
		return 0, nil
	}
	return n, err
}

// WindowSeriesKeys returns DISTINCT (__name__, labels) in the parquet window
// only. It does not scan hot_current.
func (e *Engine) WindowSeriesKeys(parquet []byte) ([]string, error) {
	if len(parquet) == 0 {
		return nil, nil
	}
	tmp, err := writeBytesTemp(parquet, "*.parquet")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(tmp) }()
	return distinctParquetSeries(e.extraMemoryLimit(), e.cfg.Threads, tmp)
}

// WindowNewSeriesCount is DISTINCT series in parquet minus those already in
// hot_current. The count is computed in DuckDB; keys are not loaded in Go.
func (e *Engine) WindowNewSeriesCount(tenant, parquetPath string) (int64, error) {
	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	var n int64
	//nolint:gosec // G201: hot table name is a package const; parquet path is server-controlled.
	q := fmt.Sprintf(`
		SELECT COUNT(*) FROM (
			SELECT DISTINCT "__name__", labels FROM read_parquet('%s')
			EXCEPT
			SELECT DISTINCT "__name__", labels FROM %s
		)`, escapePath(parquetPath), hotCurrentTable)
	start := e.clock()
	err = te.db.QueryRowContext(context.Background(), q).Scan(&n)
	if tableMissing(errString(err)) {
		return countDistinctParquet(e.extraMemoryLimit(), e.cfg.Threads, parquetPath)
	}
	if err != nil {
		return 0, err
	}
	e.log.Info("hot series except",
		"ns", tenant, "new", n, "duration_ms", e.clock().Sub(start).Milliseconds())
	return n, nil
}

// WindowDistinctCount is COUNT DISTINCT (__name__, labels) in a parquet file.
func (e *Engine) WindowDistinctCount(parquetPath string) (int64, error) {
	if parquetPath == "" {
		return 0, nil
	}
	return countDistinctParquet(e.extraMemoryLimit(), e.cfg.Threads, parquetPath)
}

// FilterWindowToSeriesLimit rewrites parquet so only series already in
// hot_current plus up to remaining new series remain. remaining<=0 keeps
// only series that already exist in hot.
func (e *Engine) FilterWindowToSeriesLimit(tenant string, parquet []byte, remaining int64) ([]byte, error) {
	if len(parquet) == 0 {
		return nil, nil
	}
	in, err := writeBytesTemp(parquet, "*.parquet")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(in) }()
	return e.filterWindowFile(tenant, in, remaining)
}

// FilterWindowPath is FilterWindowToSeriesLimit for an on-disk parquet file.
func (e *Engine) FilterWindowPath(tenant, parquetPath string, remaining int64) ([]byte, error) {
	if parquetPath == "" {
		return nil, nil
	}
	return e.filterWindowFile(tenant, parquetPath, remaining)
}

func (e *Engine) filterWindowFile(tenant, parquetPath string, remaining int64) ([]byte, error) {
	if remaining < 0 {
		remaining = 0
	}
	te, err := e.open(tenant)
	if err != nil {
		return nil, err
	}
	out, err := os.CreateTemp("", "keep-*.parquet")
	if err != nil {
		return nil, err
	}
	outPath := out.Name()
	if err := out.Close(); err != nil {
		_ = os.Remove(outPath)
		return nil, err
	}
	defer func() { _ = os.Remove(outPath) }()

	newPred := "FALSE"
	if remaining > 0 {
		newPred = fmt.Sprintf(`("__name__", labels) IN (
			SELECT "__name__", labels FROM (
				SELECT DISTINCT "__name__", labels FROM read_parquet('%s')
				EXCEPT
				SELECT DISTINCT "__name__", labels FROM %s
			) LIMIT %d
		)`, escapePath(parquetPath), hotCurrentTable, remaining)
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	//nolint:gosec // G201: hot table name is a package const; parquet path is server-controlled.
	q := fmt.Sprintf(`COPY (
		SELECT * FROM read_parquet('%s')
		WHERE ("__name__", labels) IN (SELECT DISTINCT "__name__", labels FROM %s)
		   OR (%s)
	) TO '%s' (FORMAT PARQUET)`, escapePath(parquetPath), hotCurrentTable, newPred, escapePath(outPath))
	if _, err := te.db.ExecContext(context.Background(), q); err != nil {
		if tableMissing(errString(err)) {
			return filterWindowNoHot(e.extraMemoryLimit(), e.cfg.Threads, parquetPath, outPath, remaining)
		}
		return nil, err
	}
	return os.ReadFile(outPath)
}

func filterWindowNoHot(memoryLimit string, threads int, inPath, outPath string, remaining int64) ([]byte, error) {
	if remaining <= 0 {
		return nil, nil
	}
	release, err := acquireExtraDuckDB()
	if err != nil {
		return nil, err
	}
	defer release()
	db, closer, err := openEphemeralSQL(memoryLimit, threads)
	if err != nil {
		return nil, err
	}
	defer closer()
	//nolint:gosec // G201: parquet paths are server-owned temp files.
	q := fmt.Sprintf(`COPY (
		SELECT * FROM read_parquet('%s')
		WHERE ("__name__", labels) IN (
			SELECT DISTINCT "__name__", labels FROM read_parquet('%s')
			LIMIT %d
		)
	) TO '%s' (FORMAT PARQUET)`, escapePath(inPath), escapePath(inPath), remaining, escapePath(outPath))
	if _, err := db.ExecContext(context.Background(), q); err != nil {
		return nil, err
	}
	return os.ReadFile(outPath)
}

// SeriesCountUnionWindow returns distinct series in hot_current unioned with
// the incoming parquet window (bytes). The window is not inserted.
func (e *Engine) SeriesCountUnionWindow(tenant string, parquet []byte) (int64, error) {
	if len(parquet) == 0 {
		return e.HotSeriesCount(tenant)
	}
	tmp, err := writeBytesTemp(parquet, "*.parquet")
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(tmp) }()

	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	var n int64
	//nolint:gosec // G201: hot table name is a package const; parquet path is server-controlled.
	q := fmt.Sprintf(`
		SELECT COUNT(*) FROM (
			SELECT DISTINCT "__name__", labels FROM %s
			UNION
			SELECT DISTINCT "__name__", labels FROM read_parquet('%s')
		)`, hotCurrentTable, escapePath(tmp))
	err = te.db.QueryRowContext(context.Background(), q).Scan(&n)
	if tableMissing(errString(err)) {
		return countDistinctParquet(e.extraMemoryLimit(), e.cfg.Threads, tmp)
	}
	return n, err
}

func distinctParquetSeries(memoryLimit string, threads int, path string) ([]string, error) {
	release, err := acquireExtraDuckDB()
	if err != nil {
		return nil, err
	}
	defer release()
	db, closer, err := openEphemeralSQL(memoryLimit, threads)
	if err != nil {
		return nil, err
	}
	defer closer()
	//nolint:gosec // G201: parquet path is a server-owned temp file.
	q := fmt.Sprintf(`SELECT DISTINCT "__name__", labels FROM read_parquet('%s')`, escapePath(path))
	rows, err := db.QueryContext(context.Background(), q)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var name, labels string
		if err := rows.Scan(&name, &labels); err != nil {
			return nil, err
		}
		out = append(out, seriesKey(name, labels))
	}
	return out, rows.Err()
}

func countDistinctParquet(memoryLimit string, threads int, path string) (int64, error) {
	release, err := acquireExtraDuckDB()
	if err != nil {
		return 0, err
	}
	defer release()
	db, closer, err := openEphemeralSQL(memoryLimit, threads)
	if err != nil {
		return 0, err
	}
	defer closer()
	//nolint:gosec // G201: parquet path is a server-owned temp file.
	q := fmt.Sprintf(`SELECT COUNT(*) FROM (SELECT DISTINCT "__name__", labels FROM read_parquet('%s'))`, escapePath(path))
	var n int64
	err = db.QueryRowContext(context.Background(), q).Scan(&n)
	return n, err
}

func acquireExtraDuckDB() (func(), error) {
	ctx, cancel := context.WithTimeout(context.Background(), extraDuckDBWait)
	defer cancel()
	return duckdbmem.Acquire(ctx)
}

func openEphemeralSQL(memoryLimit string, threads int) (*sql.DB, func(), error) {
	mem := memoryLimit
	if mem == "" {
		mem = duckdbmem.DefaultEphemeralLimit
	}
	connector, err := duckdb.NewConnector("", duckdbSettingsInit(threads, mem))
	if err != nil {
		return nil, nil, err
	}
	db := sql.OpenDB(connector)
	return db, func() {
		_ = db.Close()
		_ = connector.Close()
	}, nil
}

func writeBytesTemp(body []byte, pattern string) (string, error) {
	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return "", err
	}
	path := f.Name()
	_, err = f.Write(body)
	closeErr := f.Close()
	if err != nil {
		_ = os.Remove(path)
		return "", err
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return "", closeErr
	}
	return path, nil
}
