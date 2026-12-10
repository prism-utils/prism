package engine

import (
	"container/list"
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/duckdbfile"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/metrics"
	"github.com/prism-utils/prism/internal/store/metricsmeta"
	"github.com/prism-utils/prism/internal/store/segformat"
	storetenant "github.com/prism-utils/prism/internal/store/tenant"
	"golang.org/x/sync/singleflight"
)

// ErrIncompatibleDuckDBStorage is returned when an ingest .duckdb body reports
// a STORAGE_VERSION the bundled DuckDB cannot read.
var ErrIncompatibleDuckDBStorage = errors.New("incompatible duckdb storage version")

// ErrClientAbort is returned when the ingest body reader fails because the
// client closed the connection mid-upload (unexpected EOF / canceled).
var ErrClientAbort = errors.New("client abort")

func mapBodyCopyErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("%w: %w", ErrClientAbort, err)
	}
	return err
}

const (
	hotCurrentTable        = "hot_current"
	hotPrevTable           = "hot_prev"
	defaultLRUSize         = 32
	catalogConflictRetries = 8
)

// Config holds per-tenant DuckDB engine settings.
type Config struct {
	DataDir        string
	ColdDir        string
	HotWindow      time.Duration
	MaxOpenTenants int
	RowGroupSize   int
	Threads        int
	MemoryLimit    string
	// EphemeralMemoryLimit caps extra DuckDB instances (COUNT DISTINCT parquet,
	// window filter). Empty derives one third of MemoryLimit, or 128MB.
	EphemeralMemoryLimit string
	LogCoalesceMaxAge    time.Duration
	LogCoalesceMaxBytes  int64
	HotSegmentFormat     segformat.Format // parquet (default) or duckdb
	MergeSegmentFormat   segformat.Format // parquet (default) or duckdb for L0 flush
	DuckDBStorageVersion string           // STORAGE_VERSION for created .duckdb files
	// HotSnapshotReuse is how long a successful hot snapshot stays fresh for
	// ticker and replica freshness skips. Zero means every freshness check exports.
	HotSnapshotReuse time.Duration
}

// Engine manages lazy-open DuckDB databases per tenant namespace.
type Engine struct {
	cfg   Config
	clock func() time.Time
	log   *slog.Logger

	mu      sync.Mutex
	lru     *tenantLRU
	flushAt map[string]time.Time // next flush instant per tenant; reconstructed from the oldest hot row when missing

	coalesceMu sync.Mutex
	coalesce   map[logCoalesceKey]*logCoalesceBuf

	// landLocks serializes finishLogLand per tenant so concurrent lands do not
	// thrash generation/manifest/label-index updates.
	landLocks sync.Map // tenant → *sync.Mutex

	// exportGroup collapses overlapping hot snapshot exports for one tenant into
	// a single run, keyed by tenant name.
	exportGroup singleflight.Group
	exporting   sync.Map // tenant → *atomic.Int32 in-flight snapshot callers
	// lastHotExport is tenant → clock time of the last successful snapshot COPY.
	lastHotExport sync.Map
	// flushing is tenant → struct{} while that tenant's L0 COPY runs unlocked
	// after flush DDL, so opportunistic ingest cannot start a second roll.
	flushing sync.Map

	afterFlushMu sync.Mutex
	afterFlush   func(tenant, dest string)

	seriesMu         sync.Mutex
	seriesByTenant   map[string]*cachedSeries
	seriesCountGroup singleflight.Group
}

type cachedSeries struct {
	count  int64
	loaded time.Time
}

// New builds an Engine. now defaults to time.Now when nil.
func New(cfg Config, now func() time.Time) *Engine { //nolint:gocritic // Config is an options bag copied once at construction.
	if cfg.HotWindow <= 0 {
		cfg.HotWindow = 10 * time.Minute
	}
	if cfg.MaxOpenTenants <= 0 {
		cfg.MaxOpenTenants = defaultLRUSize
	}
	if cfg.RowGroupSize <= 0 {
		cfg.RowGroupSize = 1_000_000
	}
	if cfg.HotSegmentFormat == "" {
		cfg.HotSegmentFormat = segformat.Parquet
	}
	if cfg.MergeSegmentFormat == "" {
		cfg.MergeSegmentFormat = segformat.Parquet
	}
	if cfg.DuckDBStorageVersion == "" {
		cfg.DuckDBStorageVersion = segformat.DefaultStorageVersion
	}
	if now == nil {
		now = time.Now
	}
	return &Engine{
		cfg:            cfg,
		clock:          now,
		log:            slog.Default(),
		lru:            newTenantLRU(cfg.MaxOpenTenants),
		flushAt:        make(map[string]time.Time),
		coalesce:       make(map[logCoalesceKey]*logCoalesceBuf),
		seriesByTenant: make(map[string]*cachedSeries),
	}
}

// SetAfterFlush installs a callback run after a successful L0 COPY and catalog
// sync. It is invoked without the ingest lock. A nil fn clears the hook.
func (e *Engine) SetAfterFlush(fn func(tenant, dest string)) {
	e.afterFlushMu.Lock()
	defer e.afterFlushMu.Unlock()
	e.afterFlush = fn
}

func (e *Engine) callAfterFlush(tenant, dest string) {
	e.afterFlushMu.Lock()
	fn := e.afterFlush
	e.afterFlushMu.Unlock()
	if fn == nil || dest == "" {
		return
	}
	fn(tenant, dest)
}

// SetLogger installs the logger used for per-tenant flush/snapshot failures.
// A nil logger resets to slog.Default.
func (e *Engine) SetLogger(log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	e.log = log
}

// Ingest inserts a parquet window body into hot_current, stamping ts=now().
// Empty bodies are a no-op. Returns rows inserted (0 for empty).
func (e *Engine) Ingest(tenant string, body io.Reader) (int64, error) {
	tmp, n, err := writeTempFile(body, "*.parquet")
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, nil
	}
	defer func() { _ = os.Remove(tmp) }()

	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	if err := e.maybeFlushDue(tenant); err != nil {
		return 0, err
	}
	ts := e.clock().UTC()
	// DuckDB binds scalar query parameters; read_parquet file paths must be literal strings.
	//nolint:gosec // G201: hot table name is a package const; parquet path is server-controlled and cannot be bound.
	q := fmt.Sprintf(`
		INSERT INTO %s
		SELECT "__name__", labels, value, timestamp_ms, CAST(? AS TIMESTAMP) AS ts
		FROM read_parquet('%s')
	`, hotCurrentTable, escapePath(tmp))
	te.mu.Lock()
	res, err := te.db.ExecContext(context.Background(), q, ts)
	te.mu.Unlock()
	if err != nil {
		return 0, fmt.Errorf("engine: insert: %w", err)
	}
	affected, _ := res.RowsAffected()
	e.scheduleFlush(tenant)
	return affected, nil
}

// IngestDuckDB attaches a checkpointed .duckdb window and inserts its data
// table into hot_current. Only STORAGE_VERSION mismatches return
// ErrIncompatibleDuckDBStorage; corrupt or otherwise unreadable files are
// ordinary errors.
func (e *Engine) IngestDuckDB(tenant string, body io.Reader) (int64, error) {
	tmp, n, err := writeTempFile(body, "*.duckdb")
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, nil
	}
	defer func() { _ = os.Remove(tmp); _ = os.Remove(tmp + ".wal") }()

	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	if err := e.maybeFlushDue(tenant); err != nil {
		return 0, err
	}
	ts := e.clock().UTC()
	alias := "incoming"
	ctx := context.Background()
	attach := fmt.Sprintf("ATTACH '%s' AS %s (READ_ONLY)", layout.ToSlash(tmp), alias)
	te.mu.Lock()
	defer te.mu.Unlock()
	if _, err := te.db.ExecContext(ctx, attach); err != nil {
		if isDuckDBStorageVersionErr(err) {
			return 0, fmt.Errorf("%w: %w", ErrIncompatibleDuckDBStorage, err)
		}
		return 0, fmt.Errorf("engine: duckdb attach: %w", err)
	}
	//nolint:gosec // G201: table names are package consts; attach alias is fixed.
	q := fmt.Sprintf(`
		INSERT INTO %s
		SELECT "__name__", labels, value, timestamp_ms, CAST(? AS TIMESTAMP) AS ts
		FROM %s.%s
	`, hotCurrentTable, alias, duckdbfile.Table)
	res, err := te.db.ExecContext(ctx, q, ts)
	_, _ = te.db.ExecContext(ctx, "DETACH "+alias)
	if err != nil {
		return 0, fmt.Errorf("engine: duckdb insert: %w", err)
	}
	affected, _ := res.RowsAffected()
	e.scheduleFlush(tenant)
	return affected, nil
}

// isDuckDBStorageVersionErr reports DuckDB errors that mean the file's
// STORAGE_VERSION is outside the range this binary can read.
func isDuckDBStorageVersionErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "version number") ||
		(strings.Contains(msg, "storage") && strings.Contains(msg, "version")) ||
		(strings.Contains(msg, "incompatible") && strings.Contains(msg, "storage"))
}

// logArtifactPattern guards the artifact segment used in a landing path so a
// crafted artifact name cannot escape <tenant>/logs/. It admits the whole
// logs-* family (logs-raw, logs-template, logs-summary, and hyphenated variants)
// while rejecting path separators, dots, and other unsafe characters.
var logArtifactPattern = regexp.MustCompile(`^logs-[a-z0-9-]+$`)

// LandLogWindow persists a logs-* artifact window as an immutable file under
// <tenant>/logs/<artifact>/, bypassing the metrics hot catalog. The on-disk
// extension follows the body: .duckdb when the DuckDB header magic is present,
// otherwise .parquet. Logs carry a variable, per-format schema, so they are
// stored as files and read back with union_by_name at query time rather than
// inserted into the fixed metrics hot table. Empty bodies are a no-op. Returns
// bytes written (0 for empty).
func (e *Engine) LandLogWindow(tenant, artifact string, body io.Reader) (int64, error) {
	if !storetenant.TenantAllowed(tenant) {
		return 0, fmt.Errorf("engine: invalid tenant %q", tenant)
	}
	if !logArtifactPattern.MatchString(artifact) {
		return 0, fmt.Errorf("engine: invalid log artifact %q", artifact)
	}
	dir := filepath.Join(e.cfg.DataDir, tenant, "logs", artifact)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return 0, err
	}
	tmp, err := os.CreateTemp(dir, ".window-*.parquet.tmp")
	if err != nil {
		return 0, err
	}
	tmpPath := tmp.Name()
	n, copyErr := io.Copy(tmp, body)
	closeErr := tmp.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		return 0, mapBodyCopyErr(copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return 0, closeErr
	}
	if n == 0 {
		_ = os.Remove(tmpPath)
		return 0, nil
	}
	bodyBytes, err := os.ReadFile(tmpPath)
	_ = os.Remove(tmpPath)
	if err != nil {
		return 0, err
	}
	if e.coalesceEnabled() {
		return e.landLogCoalesced(tenant, artifact, bodyBytes)
	}
	format := segformat.Parquet
	if duckdbfile.HasMagic(bodyBytes) {
		format = segformat.DuckDB
	}
	final := filepath.Join(dir, segmentNameFormat(e.clock(), format))
	//nolint:gosec // G703: dir is tenant/logs/<validated-artifact>; name is segmentNameFormat
	if err := os.WriteFile(final, bodyBytes, 0o600); err != nil {
		return 0, fmt.Errorf("engine: land log window: %w", err)
	}
	if err := e.finishLogLand(tenant, artifact); err != nil {
		return n, err
	}
	return n, nil
}

// FlushDue rolls hot tables to L0 for every on-disk tenant whose hot window has elapsed.
// Per-tenant failures are logged and skipped so one bad tenant cannot block others.
func (e *Engine) FlushDue() error {
	onDisk, err := listDataTenants(e.cfg.DataDir)
	if err != nil {
		return err
	}
	for _, ns := range onDisk {
		if !storetenant.TenantAllowed(ns) {
			continue
		}
		if _, err := os.Stat(filepath.Join(e.cfg.DataDir, ns, "engine.duckdb")); err != nil {
			continue
		}
		if _, err := e.open(ns); err != nil {
			e.log.Error("flush tenant", "tenant", ns, "err", err)
		}
	}

	e.mu.Lock()
	tenants := make([]string, 0, len(e.flushAt))
	now := e.clock()
	for ns, due := range e.flushAt {
		if !now.Before(due) {
			tenants = append(tenants, ns)
		}
	}
	e.mu.Unlock()

	for _, ns := range tenants {
		if err := e.flushTenant(ns); err != nil {
			e.log.Error("flush tenant", "tenant", ns, "err", err)
		}
	}
	return nil
}

func (e *Engine) maybeFlushDue(tenant string) error {
	e.mu.Lock()
	due, ok := e.flushAt[tenant]
	now := e.clock()
	should := ok && !now.Before(due)
	e.mu.Unlock()
	if should {
		return e.flushTenant(tenant)
	}
	return nil
}

func (e *Engine) scheduleFlush(tenant string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.flushAt[tenant]; !ok {
		e.flushAt[tenant] = e.clock().Add(e.cfg.HotWindow)
	}
}

// flushCopyBarrier parks after DDL unlock and before L0 COPY. Nil in production.
var flushCopyBarrier func()

func (e *Engine) flushTenant(tenant string) error {
	if !e.beginFlush(tenant) {
		return nil
	}
	defer e.endFlush(tenant)
	te, err := e.open(tenant)
	if err != nil {
		return err
	}

	var count int
	if err := e.rollHotWindow(te, tenant, &count); err != nil {
		return err
	}
	if count == 0 {
		return nil
	}

	l0Dir := tierDir(e.cfg.DataDir, tenant, 0)
	if err := os.MkdirAll(l0Dir, 0o750); err != nil {
		return err
	}
	selectSQL := fmt.Sprintf("SELECT * FROM %s ORDER BY ts", hotPrevTable)
	format := e.cfg.MergeSegmentFormat
	if format == "" {
		format = segformat.Parquet
	}
	final := filepath.Join(l0Dir, segmentNameFormat(e.clock(), format))
	if b := flushCopyBarrier; b != nil {
		b()
	}
	switch format {
	case segformat.DuckDB:
		if err := segformat.AtomicExportDuckDB(te.snap, selectSQL, final, e.cfg.DuckDBStorageVersion, segformat.MetricsTable); err != nil {
			return fmt.Errorf("engine: copy L0 duckdb: %w", err)
		}
	default:
		if err := atomicCopyTo(te.snap, selectSQL, final, e.cfg.RowGroupSize); err != nil {
			return fmt.Errorf("engine: copy L0: %w", err)
		}
	}

	te.mu.Lock()
	_, dropErr := te.db.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE %s", hotPrevTable))
	te.mu.Unlock()
	if dropErr != nil {
		return fmt.Errorf("engine: drop hot_prev: %w", dropErr)
	}
	e.clearFlushSchedule(tenant)
	e.InvalidateSeriesCache(tenant)
	if err := metricsmeta.SyncAfterChangeRoots(context.Background(), e.cfg.DataDir, e.cfg.ColdDir, tenant); err != nil {
		return fmt.Errorf("engine: metrics catalog: %w", err)
	}
	e.callAfterFlush(tenant, final)
	return nil
}

// rollHotWindow takes the exclusive tenant lock only for catalog DDL: drop a
// leftover previous window, rename the ingest table aside, and recreate an
// empty ingest table. The L0 file copy runs unlocked so ingest and query
// connections can continue.
func (e *Engine) rollHotWindow(te *tenantEntry, tenant string, count *int) error {
	te.mu.Lock()
	defer te.mu.Unlock()
	if _, err := te.db.ExecContext(context.Background(), fmt.Sprintf(`
		DROP TABLE IF EXISTS %s;
		ALTER TABLE %s RENAME TO %s;
	`, hotPrevTable, hotCurrentTable, hotPrevTable)); err != nil {
		if !tableMissing(err.Error()) {
			return fmt.Errorf("engine: roll hot: %w", err)
		}
	}
	if err := te.ensureHotCurrent(); err != nil {
		return err
	}
	if err := te.db.QueryRowContext(context.Background(), fmt.Sprintf("SELECT COUNT(*) FROM %s", hotPrevTable)).Scan(count); err != nil {
		if tableMissing(err.Error()) {
			e.clearFlushSchedule(tenant)
			*count = 0
			return nil
		}
		return fmt.Errorf("engine: count hot_prev: %w", err)
	}
	if *count == 0 {
		_, _ = te.db.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE IF EXISTS %s", hotPrevTable))
		e.clearFlushSchedule(tenant)
	}
	return nil
}

func (e *Engine) beginFlush(tenant string) bool {
	_, loaded := e.flushing.LoadOrStore(tenant, struct{}{})
	return !loaded
}

func (e *Engine) endFlush(tenant string) {
	e.flushing.Delete(tenant)
}

func (e *Engine) clearFlushSchedule(tenant string) {
	e.mu.Lock()
	delete(e.flushAt, tenant)
	e.mu.Unlock()
}

// HotRowCount returns rows in hot_current for tests and stats.
func (e *Engine) HotRowCount(tenant string) (int64, error) {
	te, err := e.open(tenant)
	if err != nil {
		return 0, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	var n int64
	err = te.db.QueryRowContext(context.Background(), fmt.Sprintf("SELECT COUNT(*) FROM %s", hotCurrentTable)).Scan(&n)
	if tableMissing(errString(err)) {
		return 0, nil
	}
	return n, err
}

// QueryHotTs returns ts values from hot_current ordered by ts (tests).
func (e *Engine) QueryHotTs(tenant string) ([]time.Time, error) {
	te, err := e.open(tenant)
	if err != nil {
		return nil, err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	rows, err := te.db.QueryContext(context.Background(), fmt.Sprintf("SELECT ts FROM %s ORDER BY ts", hotCurrentTable))
	if err != nil {
		if tableMissing(err.Error()) {
			return nil, nil
		}
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []time.Time
	for rows.Next() {
		var ts time.Time
		if err := rows.Scan(&ts); err != nil {
			return nil, err
		}
		out = append(out, ts.UTC())
	}
	return out, rows.Err()
}

// DB returns the tenant DuckDB handle for read/query integration (caller must not close).
// The handle is unsynchronized: a read issued directly on it while the background
// lifecycle is flushing can observe the hot table mid-rename. Reads that run
// concurrently with writes should instead use the read-locked accessor.
func (e *Engine) DB(tenant string) (*sql.DB, error) {
	te, err := e.open(tenant)
	if err != nil {
		return nil, err
	}
	return te.db, nil
}

// WithRead runs fn against the tenant ingest handle under a shared lock, so a
// caller that must observe a stable catalog around a write still serializes
// against the flush rename.
func (e *Engine) WithRead(tenant string, fn func(*sql.DB) error) error {
	te, err := e.open(tenant)
	if err != nil {
		return err
	}
	te.mu.RLock()
	defer te.mu.RUnlock()
	return fn(te.db)
}

// WithQuery runs fn on the tenant query handle (a separate pool on the same
// Connector as ingest). It does not take the ingest lock, so a long scan cannot
// occupy the writer connection. Catalog and transaction conflicts from a
// concurrent flush rename are retried.
func (e *Engine) WithQuery(tenant string, fn func(*sql.DB) error) error {
	te, err := e.open(tenant)
	if err != nil {
		return err
	}
	var last error
	for range catalogConflictRetries {
		last = fn(te.query)
		if last == nil || !IsCatalogConflict(last) {
			return last
		}
	}
	return last
}

// QueryDB returns the tenant query handle. Callers must not close it.
func (e *Engine) QueryDB(tenant string) (*sql.DB, error) {
	te, err := e.open(tenant)
	if err != nil {
		return nil, err
	}
	return te.query, nil
}

// IsCatalogConflict reports a DuckDB error caused by concurrent catalog DDL
// (table rename/drop) against an open reader, which is retryable.
func IsCatalogConflict(err error) bool {
	if err == nil {
		return false
	}
	m := strings.ToLower(err.Error())
	if strings.Contains(m, "catalog error") {
		return true
	}
	if strings.Contains(m, "write-write conflict") {
		return true
	}
	if strings.Contains(m, "marked as deleted") {
		return true
	}
	if strings.Contains(m, "another transaction") {
		return true
	}
	if strings.Contains(m, "transaction") && (strings.Contains(m, "conflict") || strings.Contains(m, "conflicted")) {
		return true
	}
	if strings.Contains(m, "table with name "+hotCurrentTable+" does not exist") {
		return true
	}
	if strings.Contains(m, "table with name "+hotPrevTable+" does not exist") {
		return true
	}
	return false
}

// Close evicts all open tenant databases.
func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lru.closeAll()
}

// OpenTenants reports how many per-tenant databases are resident right now.
func (e *Engine) OpenTenants() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lru.len()
}

// HasOpen reports whether a tenant currently holds a resident database handle.
// The lookup does not refresh recency, so a reclaim pass cannot keep a cold
// tenant pinned by inspecting it.
func (e *Engine) HasOpen(tenant string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lru.contains(tenant)
}

// MaxOpenTenants reports the resident-handle ceiling actually in force, which
// is the configured value after defaulting — not the raw config field.
func (e *Engine) MaxOpenTenants() int {
	return e.cfg.MaxOpenTenants
}

// EvictedTenantsTotal counts handles closed to stay under the ceiling since
// process start. Handles closed by shutdown are a planned release, not
// saturation, and are excluded.
func (e *Engine) EvictedTenantsTotal() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lru.evicted
}

func (e *Engine) open(tenant string) (*tenantEntry, error) {
	if !storetenant.TenantAllowed(tenant) {
		return nil, fmt.Errorf("engine: invalid tenant %q", tenant)
	}
	e.mu.Lock()
	ent, err := e.openLocked(tenant)
	e.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := e.armFlushFromHot(tenant, ent); err != nil {
		return nil, err
	}
	return ent, nil
}

func (e *Engine) openLocked(tenant string) (*tenantEntry, error) {
	if ent, ok := e.lru.get(tenant); ok {
		return ent, nil
	}
	ent, err := openTenant(e.cfg.DataDir, tenant, e.cfg)
	if err != nil {
		return nil, err
	}
	if err := e.importLegacyMetricsRaw(tenant); err != nil {
		closeTenantDB(ent)
		return nil, err
	}
	if err := ent.ensureHotCurrent(); err != nil {
		closeTenantDB(ent)
		return nil, err
	}
	e.lru.add(tenant, ent)
	return ent, nil
}

// armFlushFromHot reconstructs the flush deadline from the oldest hot row when
// none is cached. An empty or missing table leaves the tenant unscheduled.
func (e *Engine) armFlushFromHot(tenant string, te *tenantEntry) error {
	e.mu.Lock()
	_, armed := e.flushAt[tenant]
	e.mu.Unlock()
	if armed {
		return nil
	}
	var min sql.NullTime
	te.mu.RLock()
	//nolint:gosec // G201: hot table name is a package const.
	err := te.db.QueryRowContext(context.Background(), fmt.Sprintf("SELECT MIN(ts) FROM %s", hotCurrentTable)).Scan(&min)
	te.mu.RUnlock()
	if err != nil {
		if tableMissing(errString(err)) {
			return nil
		}
		return fmt.Errorf("engine: min hot ts: %w", err)
	}
	if !min.Valid {
		return nil
	}
	e.mu.Lock()
	if _, ok := e.flushAt[tenant]; !ok {
		e.flushAt[tenant] = min.Time.UTC().Add(e.cfg.HotWindow)
	}
	e.mu.Unlock()
	return nil
}

type tenantEntry struct {
	db        *sql.DB
	snap      *sql.DB // snapshot and L0 COPY; must not occupy the ingest handle
	query     *sql.DB // live SELECT; must not occupy the ingest handle
	connector *duckdb.Connector
	path      string
	// mu serializes ingest against flush DDL (rename the hot table aside,
	// recreate it). L0 COPY and live SELECT run unlocked on other handles.
	mu sync.RWMutex
}

// segmentName builds a collision-free L0 filename. The ingest instant orders
// segments by time, and a random suffix keeps two flushes that land within the
// same clock resolution from overwriting each other's output on rename.
func segmentName(now time.Time) string {
	return segmentNameFormat(now, segformat.Parquet)
}

func segmentNameFormat(now time.Time, format segformat.Format) string {
	var buf [4]byte
	_, _ = rand.Read(buf[:])
	return fmt.Sprintf("%d-%s%s", now.UnixNano(), hex.EncodeToString(buf[:]), format.DotExt())
}

func duckdbSettingsInit(threads int, memLimit string) func(driver.ExecerContext) error {
	return func(exec driver.ExecerContext) error {
		ctx := context.Background()
		// DuckDB defaults spill to CWD (.tmp) or beside the database file. Store
		// containers use a read-only rootfs, so temp files must live under TMPDIR.
		tmp := os.TempDir()
		if tmp == "" {
			tmp = "/tmp"
		}
		q := fmt.Sprintf("SET temp_directory='%s'", strings.ReplaceAll(filepath.Join(tmp, "duckdb-engine"), "'", "''"))
		if _, err := exec.ExecContext(ctx, q, nil); err != nil {
			return fmt.Errorf("engine: set temp_directory: %w", err)
		}
		if _, err := exec.ExecContext(ctx, "SET preserve_insertion_order=false", nil); err != nil {
			return fmt.Errorf("engine: set preserve_insertion_order: %w", err)
		}
		if threads > 0 {
			q := fmt.Sprintf("SET threads=%d", threads)
			if _, err := exec.ExecContext(ctx, q, nil); err != nil {
				return fmt.Errorf("engine: set threads: %w", err)
			}
		}
		if memLimit != "" {
			q := fmt.Sprintf("SET memory_limit='%s'", strings.ReplaceAll(memLimit, "'", "''"))
			if _, err := exec.ExecContext(ctx, q, nil); err != nil {
				return fmt.Errorf("engine: set memory_limit: %w", err)
			}
		}
		return nil
	}
}

func openTenant(dataDir, tenant string, cfg Config) (*tenantEntry, error) { //nolint:gocritic // Config options bag.
	dir := filepath.Join(dataDir, tenant)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "engine.duckdb")
	connector, err := duckdb.NewConnector(path, duckdbSettingsInit(cfg.Threads, cfg.MemoryLimit))
	if err != nil {
		return nil, fmt.Errorf("engine: open duckdb: %w", err)
	}
	db := sql.OpenDB(connector)
	// Pin each handle to a single connection: pooling inside one handle lets a
	// reader observe a catalog snapshot from before a committed write on another
	// connection of that same handle. Separate handles on this Connector are
	// the in-process multi-connection pattern (ingest / snapshot / query).
	db.SetMaxOpenConns(1)
	snap := sql.OpenDB(connector)
	snap.SetMaxOpenConns(1)
	query := sql.OpenDB(connector)
	query.SetMaxOpenConns(1)
	metrics.DuckDBOpen(metrics.RoleEngine)
	return &tenantEntry{db: db, snap: snap, query: query, connector: connector, path: path}, nil
}

func (te *tenantEntry) ensureHotCurrent() error {
	schema := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			"__name__" VARCHAR,
			labels VARCHAR,
			value DOUBLE,
			timestamp_ms BIGINT,
			ts TIMESTAMP
		)
	`, hotCurrentTable)
	if _, err := te.db.ExecContext(context.Background(), schema); err != nil {
		return err
	}
	prev := strings.Replace(schema, hotCurrentTable, hotPrevTable, 1)
	_, err := te.db.ExecContext(context.Background(), prev)
	return err
}

func tierDir(dataDir, tenant string, tier int) string {
	return filepath.Join(dataDir, tenant, "tiers", fmt.Sprintf("L%d", tier))
}

func writeTempFile(body io.Reader, pattern string) (path string, n int64, err error) {
	f, err := os.CreateTemp("", "prism-window-"+pattern)
	if err != nil {
		return "", 0, err
	}
	path = f.Name()
	n, copyErr := io.Copy(f, body)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(path)
		return "", 0, mapBodyCopyErr(copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return "", 0, closeErr
	}
	if n == 0 {
		_ = os.Remove(path)
		return "", 0, nil
	}
	return path, n, nil
}

func escapePath(p string) string {
	return filepath.ToSlash(p)
}

func tableMissing(msg string) bool {
	return msg != "" &&
		(strings.Contains(msg, "does not exist") || strings.Contains(msg, "Catalog Error"))
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// atomicCopyTo runs COPY (selectSQL) TO finalPath via a temp file and atomic rename.
func atomicCopyTo(db *sql.DB, selectSQL, finalPath string, rowGroupSize int, args ...any) error {
	// A per-call random suffix keeps concurrent writers to the same finalPath
	// (e.g. simultaneous hot-snapshot exports for one tenant) from clobbering a
	// shared temp file; the atomic rename then publishes a complete file.
	var suffix [4]byte
	_, _ = rand.Read(suffix[:])
	tmp := fmt.Sprintf("%s.%s.tmp", finalPath, hex.EncodeToString(suffix[:]))
	copySQL := fmt.Sprintf(
		`COPY (%s) TO '%s' (FORMAT parquet, ROW_GROUP_SIZE %d)`,
		selectSQL, escapePath(tmp), rowGroupSize,
	)
	if _, err := db.ExecContext(context.Background(), copySQL, args...); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, finalPath); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("engine: rename: %w", err)
	}
	return nil
}

// tenantLRU bounds open DuckDB connections.
type tenantLRU struct {
	max   int
	items map[string]*list.Element
	order *list.List
	// evicted counts capacity-driven closes only, so the number stays a
	// saturation signal rather than a shutdown artifact.
	evicted int64
}

type lruItem struct {
	tenant string
	entry  *tenantEntry
}

func newTenantLRU(max int) *tenantLRU {
	return &tenantLRU{max: max, items: make(map[string]*list.Element), order: list.New()}
}

func (l *tenantLRU) get(tenant string) (*tenantEntry, bool) {
	el, ok := l.items[tenant]
	if !ok {
		return nil, false
	}
	l.order.MoveToFront(el)
	return el.Value.(*lruItem).entry, true
}

func (l *tenantLRU) contains(tenant string) bool {
	_, ok := l.items[tenant]
	return ok
}

func (l *tenantLRU) add(tenant string, ent *tenantEntry) {
	if el, ok := l.items[tenant]; ok {
		el.Value.(*lruItem).entry = ent
		l.order.MoveToFront(el)
		return
	}
	el := l.order.PushFront(&lruItem{tenant: tenant, entry: ent})
	l.items[tenant] = el
	for l.order.Len() > l.max {
		l.evictOldest()
		l.evicted++
	}
}

func (l *tenantLRU) len() int {
	return l.order.Len()
}

func (l *tenantLRU) evictOldest() {
	el := l.order.Back()
	if el == nil {
		return
	}
	item := el.Value.(*lruItem)
	closeTenantDB(item.entry)
	delete(l.items, item.tenant)
	l.order.Remove(el)
}

func closeTenantDB(te *tenantEntry) {
	if te == nil {
		return
	}
	if te.query != nil {
		_ = te.query.Close()
		te.query = nil
	}
	if te.snap != nil {
		_ = te.snap.Close()
		te.snap = nil
	}
	if te.db != nil {
		_ = te.db.Close()
		te.db = nil
		metrics.DuckDBClose(metrics.RoleEngine)
	}
	te.connector = nil
}

func (l *tenantLRU) closeAll() error {
	for l.order.Len() > 0 {
		l.evictOldest()
	}
	return nil
}

// ListL0 returns L0 segment paths for a tenant.
func ListL0(dataDir, tenant string) ([]string, error) {
	dir := tierDir(dataDir, tenant, 0)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var paths []string
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		ext := filepath.Ext(e.Name())
		if ext != ".parquet" && ext != ".duckdb" {
			continue
		}
		paths = append(paths, filepath.Join(dir, e.Name()))
	}
	return paths, nil
}
