package query

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/metrics"
	"github.com/prism-utils/prism/internal/store/segformat"
)

const liveEngineAlias = "engine_live"

func liveTableExists(ctx context.Context, q interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, table string) bool {
	//nolint:gosec // G201: table name is a package const, not user input.
	_, err := q.ExecContext(ctx, fmt.Sprintf("SELECT 1 FROM %s LIMIT 0", table))
	return err == nil
}

func bindLiveMetricsView(ctx context.Context, conn *sql.Conn, tenantRoot string, opts *metricsOpenOpts) error {
	sqlText, err := liveMetricsUnionSQL(ctx, conn, tenantRoot, opts, "")
	if err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "CREATE OR REPLACE TEMP VIEW "+sandboxMetricsView+" AS "+sqlText); err != nil {
		return fmt.Errorf("query: live metrics view: %w", err)
	}
	return nil
}

// liveMetricsUnionSQL builds hot_current ∪ hot_prev ∪ overlapping tier files.
// Paths under /hot/ are omitted so a ticker snapshot cannot double-count live rows.
// When engineAlias is set, hot tables are read as alias.hot_current (ATTACH).
func liveMetricsUnionSQL(ctx context.Context, conn *sql.Conn, tenantRoot string, opts *metricsOpenOpts, engineAlias string) (string, error) {
	if opts == nil {
		opts = &metricsOpenOpts{}
	}
	hotQual := func(table string) string {
		if engineAlias == "" {
			return table
		}
		return engineAlias + "." + table
	}
	parts := []string{
		fmt.Sprintf(`SELECT "__name__", labels, value, timestamp_ms, ts FROM %s`, hotQual(hotCurrentTable)),
	}
	if liveTableExists(ctx, conn, hotQual(hotPrevTable)) {
		parts = append(parts, fmt.Sprintf(
			`SELECT "__name__", labels, value, timestamp_ms, ts FROM %s`, hotQual(hotPrevTable),
		))
	}
	if !opts.HotOnly {
		sources, err := collectMetricsSources(ctx, tenantRoot, opts)
		if err != nil {
			return "", err
		}
		for i, s := range sources {
			if strings.Contains(filepath.ToSlash(s.Path), "/hot/") {
				continue
			}
			ext := filepath.Ext(s.Path)
			if ext == ".duckdb" || segformat.IsDuckDB(s.Path) {
				alias := fmt.Sprintf("live_seg_%d", i)
				q := fmt.Sprintf("ATTACH '%s' AS %s (READ_ONLY)", layout.ToSlash(s.Path), alias)
				if _, err := conn.ExecContext(ctx, q); err != nil {
					msg := strings.ToLower(err.Error())
					if !strings.Contains(msg, "already") {
						return "", fmt.Errorf("query: attach %s: %w", s.Path, err)
					}
				}
				parts = append(parts, fmt.Sprintf(
					`SELECT "__name__", labels, value, timestamp_ms, ts FROM %s.%s`,
					alias, segformat.MetricsTable,
				))
				continue
			}
			parts = append(parts, fmt.Sprintf(
				`SELECT "__name__", labels, value, timestamp_ms, ts FROM read_parquet('%s')`,
				layout.ToSlash(s.Path),
			))
		}
	}
	union := strings.Join(parts, " UNION ALL ")
	if !AssertNoUnionByName(union) {
		return "", fmt.Errorf("query: live union must not use union_by_name or filename")
	}
	return union, nil
}

func prepareWriterSQLConn(ctx context.Context, eng *engine.Engine, ns, tenantRoot string, opts *metricsOpenOpts, limits sandboxLimits) (*sql.Conn, func(), error) {
	conn, cleanup, err := openSandboxConn(ctx, tenantRoot, limits, metrics.RoleSQL)
	if err != nil {
		return nil, nil, err
	}
	enginePath := filepath.Join(tenantRoot, "engine.duckdb")
	attach := fmt.Sprintf("ATTACH '%s' AS %s (READ_ONLY)", layout.ToSlash(enginePath), liveEngineAlias)
	if _, err := conn.ExecContext(ctx, attach); err != nil {
		cleanup()
		return prepareSQLOnQueryConn(ctx, eng, ns, tenantRoot, opts, limits)
	}
	sqlText, err := liveMetricsUnionSQL(ctx, conn, tenantRoot, opts, liveEngineAlias)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	if _, err := conn.ExecContext(ctx, "CREATE VIEW "+sandboxMetricsView+" AS "+sqlText); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("query: writer sql metrics view: %w", err)
	}
	if err := bindWriterSQLExtras(ctx, conn, tenantRoot, opts, limits); err != nil {
		cleanup()
		return nil, nil, err
	}
	if err := lockSandbox(ctx, conn); err != nil {
		cleanup()
		return nil, nil, err
	}
	return conn, cleanup, nil
}

func prepareSQLOnQueryConn(ctx context.Context, eng *engine.Engine, ns, tenantRoot string, opts *metricsOpenOpts, limits sandboxLimits) (*sql.Conn, func(), error) {
	//nolint:contextcheck // query handle open uses engine-internal context; request ctx applies to Conn below.
	db, err := eng.QueryDB(ns)
	if err != nil {
		return nil, nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = conn.Close() }
	if err := bindLiveMetricsView(ctx, conn, tenantRoot, opts); err != nil {
		cleanup()
		return nil, nil, err
	}
	if err := bindWriterSQLExtras(ctx, conn, tenantRoot, opts, limits); err != nil {
		cleanup()
		return nil, nil, err
	}
	return conn, cleanup, nil
}

func bindWriterSQLExtras(ctx context.Context, conn *sql.Conn, tenantRoot string, opts *metricsOpenOpts, limits sandboxLimits) error {
	if opts == nil {
		opts = &metricsOpenOpts{}
	}
	logFiles, err := listLogSegmentFiles(tenantRoot, limits.ColdDir)
	if err != nil {
		return wrapSandboxErr(err)
	}
	catalogOpts := logsCatalogOpts{WithIngestTS: true}
	if !opts.Start.IsZero() {
		catalogOpts.StartNs = opts.Start.UnixNano()
	}
	if !opts.End.IsZero() {
		catalogOpts.EndNs = opts.End.UnixNano()
	}
	logFiles = filterLogFiles(logFiles, catalogOpts)
	logFiles = filterExistingLogFiles(logFiles)
	if err := attachLogsDuckDB(ctx, conn, logFiles); err != nil {
		return wrapSandboxErr(err)
	}
	if err := bindLogsSandboxViews(ctx, conn, logFiles, catalogOpts); err != nil {
		return wrapSandboxErr(err)
	}
	if err := bindAlertEventsView(ctx, conn, tenantRoot, limits.ColdDir); err != nil {
		return wrapSandboxErr(err)
	}
	if err := bindMaterializationViews(ctx, conn, tenantRoot, limits.MatNames); err != nil {
		return wrapSandboxErr(err)
	}
	return nil
}
