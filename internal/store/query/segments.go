package query

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/segformat"
)

// metricsSource is one hot/tier file contributing to the sandbox metrics view.
type metricsSource struct {
	Path  string
	Alias string // set for duckdb after ATTACH; empty for parquet
}

func attachMetricsDuckDB(ctx context.Context, conn *sql.Conn, sources []metricsSource) ([]metricsSource, error) {
	out := make([]metricsSource, 0, len(sources))
	for i := range sources {
		if !segformat.IsDuckDB(sources[i].Path) {
			out = append(out, sources[i])
			continue
		}
		alias := fmt.Sprintf("mseg_%d", i)
		ok, err := attachDuckDBMetricsTable(ctx, conn, sources[i].Path, alias)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		sources[i].Alias = alias
		out = append(out, sources[i])
	}
	return out, nil
}

type execContext = interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// attachDuckDBMetricsTable ATTACHes path as alias when it has a metrics table.
// Files that attach but lack that table (logs duckdb, mid-merge empty) are
// detached and skipped so one bad sibling cannot 500 the whole union.
func attachDuckDBMetricsTable(ctx context.Context, q execContext, path, alias string) (bool, error) {
	stmt := fmt.Sprintf("ATTACH '%s' AS %s (READ_ONLY)", layout.ToSlash(path), alias)
	if _, err := q.ExecContext(ctx, stmt); err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "already") {
			return liveTableExists(ctx, q, alias+"."+segformat.MetricsTable), nil
		}
		return false, fmt.Errorf("attach metrics %s: %w", path, err)
	}
	if liveTableExists(ctx, q, alias+"."+segformat.MetricsTable) {
		return true, nil
	}
	_, _ = q.ExecContext(ctx, "DETACH "+alias)
	return false, nil
}

func sandboxMetricsUnionSQLFromSources(sources []metricsSource) (string, error) {
	if len(sources) == 0 {
		return emptyMetricsViewSQL, nil
	}
	var parts []string
	for _, s := range sources {
		switch {
		case s.Alias != "":
			parts = append(parts, fmt.Sprintf(
				`SELECT "__name__", labels, value, timestamp_ms, ts FROM %s.%s`,
				s.Alias, segformat.MetricsTable,
			))
		default:
			parts = append(parts, fmt.Sprintf(
				`SELECT "__name__", labels, value, timestamp_ms, ts FROM read_parquet('%s')`,
				layout.ToSlash(s.Path),
			))
		}
	}
	sqlText := strings.Join(parts, " UNION ALL ")
	if !AssertNoUnionByName(sqlText) {
		return "", fmt.Errorf("view SQL must not use union_by_name or filename")
	}
	return sqlText, nil
}

// sandboxMetricsUnionSQL builds a metrics UNION ALL from parquet sources under
// tenantRoot (hot and optionally tiers). .duckdb paths are omitted because they
// need ATTACH aliases before projection.
func sandboxMetricsUnionSQL(ctx context.Context, tenantRoot string, opts *metricsOpenOpts) (string, error) {
	sources, err := collectMetricsSources(ctx, tenantRoot, opts)
	if err != nil {
		return "", err
	}
	var parquetOnly []metricsSource
	for _, s := range sources {
		if segformat.IsParquet(s.Path) {
			parquetOnly = append(parquetOnly, s)
		}
	}
	return sandboxMetricsUnionSQLFromSources(parquetOnly)
}

func safeTenantSegmentFile(absTenantRoot, path string) (bool, error) {
	return safeTenantParquetFile(absTenantRoot, path)
}

func listLogSegmentFiles(tenantRoot, coldDir string) ([]logFileMeta, error) {
	absRoot, err := filepath.Abs(tenantRoot)
	if err != nil {
		return nil, err
	}
	if resolved, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = resolved
	}
	absRoot = filepath.Clean(absRoot)
	return globalLogsMetaCache.getOrScan(absRoot, coldDir)
}

func attachLogsDuckDB(ctx context.Context, conn *sql.Conn, files []logFileMeta) error {
	for i, f := range files {
		if segformat.Payload(f.Path) != segformat.DuckDB {
			continue
		}
		alias := fmt.Sprintf("lseg_%d", i)
		q := fmt.Sprintf("ATTACH '%s' AS %s (READ_ONLY)", layout.ToSlash(f.Path), alias)
		if _, err := conn.ExecContext(ctx, q); err != nil {
			continue
		}
		files[i].duckAlias = alias
		rel := segformat.LogsRelationForPath(f.Path)
		//nolint:gosec // G201: alias/rel are server-assigned; path already tenant-validated.
		desc := fmt.Sprintf(
			`SELECT COUNT(*) > 0 FROM (DESCRIBE SELECT * FROM %s.%s) WHERE column_name = '%s'`,
			alias, rel, lokiTSColumn,
		)
		var has bool
		if err := conn.QueryRowContext(ctx, desc).Scan(&has); err != nil {
			files[i].duckAlias = ""
			continue
		}
		files[i].HasIngestTS = has
	}
	return nil
}

func buildLogsRelationSQLMixed(files []logFileMeta, opts logsCatalogOpts) (string, error) {
	if len(files) == 0 {
		if opts.WithIngestTS {
			return emptyLokiLogsViewSQL, nil
		}
		return emptyLogsViewSQL, nil
	}
	var parquet []logFileMeta
	var duck []logFileMeta
	for _, f := range files {
		switch segformat.Payload(f.Path) {
		case segformat.DuckDB:
			if f.duckAlias != "" {
				duck = append(duck, f)
			}
		case segformat.Parquet:
			parquet = append(parquet, f)
		}
	}
	if len(parquet) == 0 && len(duck) == 0 {
		if opts.WithIngestTS {
			return emptyLokiLogsViewSQL, nil
		}
		return emptyLogsViewSQL, nil
	}

	var parts []string
	if len(parquet) > 0 {
		parts = append(parts, buildLogsRelationSQL(parquet, opts))
	}
	for _, f := range duck {
		alias := f.duckAlias
		rel := segformat.LogsRelationForPath(f.Path)
		sel := fmt.Sprintf("SELECT * FROM %s.%s", alias, rel)
		if opts.WithIngestTS {
			if f.HasIngestTS {
				sel = fmt.Sprintf(
					`SELECT s.* EXCLUDE (%s), COALESCE(s.%s, %d::BIGINT) AS %s FROM %s.%s AS s`,
					lokiTSColumn, lokiTSColumn, f.MinTsNs, lokiTSColumn, alias, rel,
				)
			} else {
				sel = fmt.Sprintf(
					`SELECT *, %d::BIGINT AS %s FROM %s.%s`,
					f.MinTsNs, lokiTSColumn, alias, rel,
				)
			}
		}
		if opts.OmitMessage {
			sel = fmt.Sprintf(`SELECT * EXCLUDE (%s) FROM (%s)`, lokiMessageColumn, sel)
		}
		parts = append(parts, sel)
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	return strings.Join(parts, " UNION ALL BY NAME "), nil
}
