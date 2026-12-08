package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"

	duckdb "github.com/marcboeker/go-duckdb/v2"
)

// HotSeriesCount returns distinct (__name__, labels) pairs in hot_current.
func (e *Engine) HotSeriesCount(tenant string) (int64, error) {
	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	var n int64
	//nolint:gosec // G201: hot table name is a package const.
	q := fmt.Sprintf(`SELECT COUNT(*) FROM (SELECT DISTINCT "__name__", labels FROM %s)`, hotCurrentTable)
	err = te.db.QueryRowContext(context.Background(), q).Scan(&n)
	if tableMissing(errString(err)) {
		return 0, nil
	}
	return n, err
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
		return countParquetSeriesFile(tmp)
	}
	return n, err
}

func countParquetSeriesFile(path string) (int64, error) {
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	var n int64
	//nolint:gosec // G201: parquet path is a server-owned temp file.
	q := fmt.Sprintf(`SELECT COUNT(*) FROM (SELECT DISTINCT "__name__", labels FROM read_parquet('%s'))`, escapePath(path))
	err = db.QueryRowContext(context.Background(), q).Scan(&n)
	return n, err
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
