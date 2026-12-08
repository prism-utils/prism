package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
)

const seriesCacheTTL = 30 * time.Second

func seriesKey(name, labels string) string {
	return name + "\x1f" + labels
}

// HotSeriesCount returns distinct (__name__, labels) pairs in hot_current.
func (e *Engine) HotSeriesCount(tenant string) (int64, error) {
	keys, err := e.hotSeriesKeysUncached(tenant)
	if err != nil {
		return 0, err
	}
	return int64(len(keys)), nil
}

// CachedHotSeries returns the tenant's hot series set. The DISTINCT scan of
// hot_current runs at most once per TTL (or after flush). Callers must not
// mutate the returned map.
func (e *Engine) CachedHotSeries(tenant string) (map[string]struct{}, error) {
	e.seriesMu.Lock()
	cached := e.seriesByTenant[tenant]
	fresh := cached != nil && e.clock().Sub(cached.loaded) < seriesCacheTTL
	if fresh {
		e.seriesMu.Unlock()
		return cached.keys, nil
	}
	e.seriesMu.Unlock()

	keys, err := e.hotSeriesKeysUncached(tenant)
	if err != nil {
		return nil, err
	}
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		set[k] = struct{}{}
	}
	e.seriesMu.Lock()
	e.seriesByTenant[tenant] = &cachedSeries{keys: set, loaded: e.clock()}
	e.seriesMu.Unlock()
	return set, nil
}

// NoteSeries adds keys to the cached set without scanning hot_current.
func (e *Engine) NoteSeries(tenant string, keys []string) {
	if len(keys) == 0 {
		return
	}
	e.seriesMu.Lock()
	defer e.seriesMu.Unlock()
	cached := e.seriesByTenant[tenant]
	if cached == nil {
		cached = &cachedSeries{keys: make(map[string]struct{}), loaded: e.clock()}
		e.seriesByTenant[tenant] = cached
	}
	for _, k := range keys {
		cached.keys[k] = struct{}{}
	}
}

// InvalidateSeriesCache drops the tenant cache (flush/merge emptied hot).
func (e *Engine) InvalidateSeriesCache(tenant string) {
	e.seriesMu.Lock()
	delete(e.seriesByTenant, tenant)
	e.seriesMu.Unlock()
}

func (e *Engine) hotSeriesKeysUncached(tenant string) ([]string, error) {
	te, err := e.open(tenant)
	if err != nil {
		return nil, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	//nolint:gosec // G201: hot table name is a package const.
	q := fmt.Sprintf(`SELECT DISTINCT "__name__", labels FROM %s`, hotCurrentTable)
	rows, err := te.db.QueryContext(context.Background(), q)
	if err != nil {
		if tableMissing(errString(err)) {
			return nil, nil
		}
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
	return distinctParquetSeries(tmp)
}

// FilterParquetKeepSeries rewrites parquet so only rows whose series key is in
// keep remain. keep keys are "__name__" + unit-separator + labels.
func (e *Engine) FilterParquetKeepSeries(parquet []byte, keep map[string]struct{}) ([]byte, error) {
	if len(parquet) == 0 || len(keep) == 0 {
		return nil, nil
	}
	in, err := writeBytesTemp(parquet, "*.parquet")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(in) }()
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

	lits := make([]string, 0, len(keep))
	for k := range keep {
		lits = append(lits, sqlLit(k))
	}
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	//nolint:gosec // G201: parquet paths are server-owned temp files; keys are quoted.
	q := fmt.Sprintf(`COPY (
		SELECT * FROM read_parquet('%s')
		WHERE ("__name__" || CHR(31) || labels) IN (%s)
	) TO '%s' (FORMAT PARQUET)`, escapePath(in), strings.Join(lits, ","), escapePath(outPath))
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
		keys, kerr := distinctParquetSeries(tmp)
		return int64(len(keys)), kerr
	}
	return n, err
}

func distinctParquetSeries(path string) ([]string, error) {
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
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

func sqlLit(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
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
