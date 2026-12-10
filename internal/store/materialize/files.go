package materialize

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/layout"
)

const seedName = "_seed.parquet"

// LiveFiles lists non-compacted materialization parquet (or duckdb) files.
func LiveFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	compacted := layout.CompactedSet(entries)
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if layout.IsCompactedMarker(name) || layout.IsCompactedMarkerTemp(name) {
			continue
		}
		if name == seedName || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		if _, skip := compacted[name]; skip {
			continue
		}
		switch {
		case strings.HasSuffix(name, ".parquet"), strings.HasSuffix(name, ".duckdb"):
			out = append(out, filepath.Join(dir, name))
		}
	}
	return out, nil
}

// ViewSQL is the sandbox SELECT for mat_<name>. It never mentions tiers or hot.
func ViewSQL(files []string) string {
	if len(files) == 0 {
		return "SELECT NULL WHERE 1=0"
	}
	parts := make([]string, 0, len(files))
	for _, f := range files {
		if strings.HasSuffix(f, ".duckdb") {
			continue
		}
		parts = append(parts, fmt.Sprintf("SELECT * FROM read_parquet(%s)", quotePath(f)))
	}
	if len(parts) == 0 {
		return "SELECT NULL WHERE 1=0"
	}
	return strings.Join(parts, " UNION ALL ")
}

func quotePath(path string) string {
	return "'" + strings.ReplaceAll(layout.ToSlash(path), "'", "''") + "'"
}

// StatMaxBucket returns MAX(bucket) from a materialization parquet. A missing
// bucket column or unreadable file is an error so retention can skip the file
// instead of treating it as expired. A NULL max (empty file) is a zero time.
func StatMaxBucket(path string) (time.Time, error) {
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return time.Time{}, err
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()

	var maxBucket sql.NullTime
	//nolint:gosec // G201: parquet path is a server-owned materialization file.
	q := fmt.Sprintf("SELECT MAX(bucket) FROM read_parquet('%s')", layout.ToSlash(path))
	err = db.QueryRowContext(context.Background(), q).Scan(&maxBucket)
	if err != nil {
		return time.Time{}, err
	}
	if !maxBucket.Valid {
		return time.Time{}, nil
	}
	return maxBucket.Time.UTC(), nil
}
