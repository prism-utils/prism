package metricsmeta

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/layout"
	"github.com/prism-utils/prism/internal/store/segformat"
)

const labelIndexName = ".label_index.json"

// SeriesRecord is one distinct metrics series with the ingest-time window it
// was observed in. MinMs/MaxMs are Unix milliseconds.
type SeriesRecord struct {
	Name  string `json:"name"`
	Text  string `json:"text"`
	MinMs int64  `json:"min_ms"`
	MaxMs int64  `json:"max_ms"`
}

// LabelIndex is a generation-stamped catalog of distinct series. Hot snapshot
// series are overlaid at query time and are not stored here.
type LabelIndex struct {
	Generation uint64         `json:"generation"`
	Series     []SeriesRecord `json:"series"`
}

var labelIndexLocks sync.Map // tenant data-dir key -> *sync.Mutex

func labelIndexMu(dataDir, tenant string) *sync.Mutex {
	key := filepath.Join(dataDir, tenant, "tiers")
	v, _ := labelIndexLocks.LoadOrStore(key, &sync.Mutex{})
	return v.(*sync.Mutex)
}

func labelIndexPath(dataDir, tenant string) string {
	return filepath.Join(dataDir, tenant, "tiers", labelIndexName)
}

// ReadLabelIndex loads the index; missing or corrupt file yields empty index.
func ReadLabelIndex(dataDir, tenant string) (LabelIndex, error) {
	path := labelIndexPath(dataDir, tenant)
	b, err := os.ReadFile(path) //nolint:gosec // G304: path is dataDir/tenant/tiers/.label_index.json
	if err != nil {
		if os.IsNotExist(err) {
			return LabelIndex{}, nil
		}
		return LabelIndex{}, err
	}
	var idx LabelIndex
	if err := json.Unmarshal(b, &idx); err != nil {
		ts := time.Now().UTC().Format("20060102T150405Z")
		_ = os.Rename(path, path+".corrupt-"+ts)
		//nolint:nilerr // corrupt index is recovered by quarantine + empty rebuild
		return LabelIndex{}, nil
	}
	return idx, nil
}

func writeLabelIndexLocked(dataDir, tenant string, idx LabelIndex) error {
	path := labelIndexPath(dataDir, tenant)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	b, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), labelIndexName+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// EnsureLabelIndex rebuilds the series catalog when the generation stamp is stale.
func EnsureLabelIndex(ctx context.Context, dataDir, coldDir, tenant string) (LabelIndex, error) {
	mu := labelIndexMu(dataDir, tenant)
	mu.Lock()
	defer mu.Unlock()

	gen, err := ReadGeneration(dataDir, tenant)
	if err != nil {
		return LabelIndex{}, err
	}
	idx, err := ReadLabelIndex(dataDir, tenant)
	if err != nil {
		return LabelIndex{}, err
	}
	if idx.Generation == gen && len(idx.Series) > 0 {
		return idx, nil
	}
	paths, err := listTierSegmentPaths(dataDir, coldDir, tenant)
	if err != nil {
		return LabelIndex{}, err
	}
	series, err := distinctSeriesFromFiles(ctx, paths)
	if err != nil {
		return LabelIndex{}, err
	}
	idx = LabelIndex{Generation: gen, Series: series}
	if err := writeLabelIndexLocked(dataDir, tenant, idx); err != nil {
		return LabelIndex{}, err
	}
	return idx, nil
}

// MergeLabelIndexFromParquet adds distinct series from one flushed or merged
// segment and stamps the index at the current generation.
func MergeLabelIndexFromParquet(dataDir, tenant, segmentPath string) error {
	mu := labelIndexMu(dataDir, tenant)
	mu.Lock()
	defer mu.Unlock()

	gen, err := ReadGeneration(dataDir, tenant)
	if err != nil {
		return err
	}
	idx, err := ReadLabelIndex(dataDir, tenant)
	if err != nil {
		return err
	}
	recs, err := distinctSeriesFromFiles(context.Background(), []string{segmentPath})
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	seen := seriesByKey(idx.Series)
	mergeSeries(seen, recs)
	idx.Generation = gen
	idx.Series = seriesList(seen)
	return writeLabelIndexLocked(dataDir, tenant, idx)
}

// CarryLabelIndex re-stamps an index that was current at fromGen, for a write
// that changed nothing searchable. An index that was already stale at fromGen
// is left alone so the rebuild still happens.
func CarryLabelIndex(dataDir, tenant string, fromGen uint64) error {
	mu := labelIndexMu(dataDir, tenant)
	mu.Lock()
	defer mu.Unlock()

	gen, err := ReadGeneration(dataDir, tenant)
	if err != nil {
		return err
	}
	idx, err := ReadLabelIndex(dataDir, tenant)
	if err != nil {
		return err
	}
	if idx.Generation != fromGen || idx.Series == nil {
		return nil
	}
	idx.Generation = gen
	return writeLabelIndexLocked(dataDir, tenant, idx)
}

type hotOverlayEntry struct {
	size   int64
	mtime  int64
	series []SeriesRecord
}

var (
	hotOverlayMu    sync.Mutex
	hotOverlayCache = map[string]hotOverlayEntry{}
)

// OverlayHot unions series from the tenant hot snapshot into idx. The overlay
// is process-local and keyed by snapshot size and mtime. Missing snapshots are
// a no-op so a replica with only tiers still serves the stamped index.
func OverlayHot(ctx context.Context, dataDir, tenant string, idx LabelIndex) (LabelIndex, error) {
	var path string
	var fi os.FileInfo
	for _, rel := range []string{hotRelParquet, hotRelDuckDB} {
		p := filepath.Join(dataDir, tenant, filepath.FromSlash(rel))
		st, err := os.Stat(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return LabelIndex{}, err
		}
		path = p
		fi = st
		break
	}
	if path == "" {
		return idx, nil
	}
	key := filepath.Join(dataDir, tenant)
	hotOverlayMu.Lock()
	ent, ok := hotOverlayCache[key]
	if ok && ent.size == fi.Size() && ent.mtime == fi.ModTime().UnixNano() {
		series := ent.series
		hotOverlayMu.Unlock()
		return unionIndex(idx, series), nil
	}
	hotOverlayMu.Unlock()

	recs, err := distinctSeriesFromFiles(ctx, []string{path})
	if err != nil {
		return LabelIndex{}, err
	}
	hotOverlayMu.Lock()
	hotOverlayCache[key] = hotOverlayEntry{size: fi.Size(), mtime: fi.ModTime().UnixNano(), series: recs}
	hotOverlayMu.Unlock()
	return unionIndex(idx, recs), nil
}

func unionIndex(idx LabelIndex, extra []SeriesRecord) LabelIndex {
	seen := seriesByKey(idx.Series)
	mergeSeries(seen, extra)
	out := idx
	out.Series = seriesList(seen)
	return out
}

func listTierSegmentPaths(dataDir, coldDir, tenant string) ([]string, error) {
	roots := []string{dataDir}
	if layout.ColdEnabled(coldDir) {
		roots = append(roots, coldDir)
	}
	var out []string
	for _, root := range roots {
		for tier := 0; tier <= 8; tier++ {
			dir := layout.TierDir(root, tenant, tier)
			entries, err := os.ReadDir(dir)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return nil, err
			}
			retired := layout.CompactedSet(entries)
			for _, e := range entries {
				name := e.Name()
				if e.IsDir() || name[0] == '.' || !isSegmentName(name) {
					continue
				}
				if _, held := retired[name]; held {
					continue
				}
				out = append(out, filepath.Join(dir, name))
			}
		}
	}
	return out, nil
}

func seriesKey(rec SeriesRecord) string {
	return rec.Name + "\x00" + rec.Text
}

func seriesByKey(recs []SeriesRecord) map[string]SeriesRecord {
	seen := make(map[string]SeriesRecord, len(recs))
	for _, rec := range recs {
		seen[seriesKey(rec)] = rec
	}
	return seen
}

func mergeSeries(seen map[string]SeriesRecord, recs []SeriesRecord) {
	for _, rec := range recs {
		key := seriesKey(rec)
		cur, ok := seen[key]
		if !ok {
			seen[key] = rec
			continue
		}
		if rec.MinMs != 0 && (cur.MinMs == 0 || rec.MinMs < cur.MinMs) {
			cur.MinMs = rec.MinMs
		}
		if rec.MaxMs > cur.MaxMs {
			cur.MaxMs = rec.MaxMs
		}
		seen[key] = cur
	}
}

func seriesList(seen map[string]SeriesRecord) []SeriesRecord {
	out := make([]SeriesRecord, 0, len(seen))
	for _, rec := range seen {
		out = append(out, rec)
	}
	return out
}

func distinctSeriesFromFiles(ctx context.Context, paths []string) ([]SeriesRecord, error) {
	if len(paths) == 0 {
		return []SeriesRecord{}, nil
	}
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = connector.Close() }()
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()

	seen := map[string]SeriesRecord{}
	for i, path := range paths {
		recs, err := distinctSeries(ctx, db, path, i)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		mergeSeries(seen, recs)
	}
	return seriesList(seen), nil
}

func distinctSeries(ctx context.Context, db *sql.DB, path string, seq int) ([]SeriesRecord, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	var (
		rows *sql.Rows
		err  error
	)
	if segformat.IsDuckDB(path) {
		alias := fmt.Sprintf("mlabel_%d", seq)
		//nolint:gosec // G201: path is a server-owned tenant segment; alias is a counter.
		attach := "ATTACH '" + layout.ToSlash(path) + "' AS " + alias + " (READ_ONLY)"
		if _, err := db.ExecContext(ctx, attach); err != nil {
			return nil, err
		}
		defer func() { _, _ = db.ExecContext(ctx, "DETACH "+alias) }()
		rows, err = queryDistinctSeries(ctx, db, alias+"."+segformat.MetricsTable)
	} else {
		//nolint:gosec // G201: path is a server-owned tenant segment.
		src := "read_parquet('" + layout.ToSlash(path) + "')"
		rows, err = queryDistinctSeries(ctx, db, src)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []SeriesRecord
	for rows.Next() {
		var rec SeriesRecord
		if err := rows.Scan(&rec.Name, &rec.Text, &rec.MinMs, &rec.MaxMs); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func queryDistinctSeries(ctx context.Context, db *sql.DB, source string) (*sql.Rows, error) {
	//nolint:gosec // G201: source is read_parquet of a server path or an ATTACH alias.
	q := `SELECT COALESCE(CAST("__name__" AS VARCHAR), ''),
		COALESCE(CAST(labels AS VARCHAR), ''),
		CAST(MIN(epoch_ms(ts)) AS BIGINT),
		CAST(MAX(epoch_ms(ts)) AS BIGINT)
	FROM ` + source + ` GROUP BY 1, 2`
	rows, err := db.QueryContext(ctx, q)
	if err == nil {
		return rows, nil
	}
	//nolint:gosec // G201: source is read_parquet of a server path or an ATTACH alias.
	fallback := `SELECT COALESCE(CAST("__name__" AS VARCHAR), ''),
		COALESCE(CAST(labels AS VARCHAR), ''),
		CAST(MIN(timestamp_ms) AS BIGINT),
		CAST(MAX(timestamp_ms) AS BIGINT)
	FROM ` + source + ` GROUP BY 1, 2`
	return db.QueryContext(ctx, fallback)
}
