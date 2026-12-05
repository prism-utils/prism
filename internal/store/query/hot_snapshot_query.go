package query

import (
	"os"
	"path/filepath"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
)

func maybeExportHotSnapshot(runJobs, skip bool, age time.Duration, dataDir, ns string, eng *engine.Engine) error {
	if !runJobs {
		return nil
	}
	if skip && hotSnapshotFresh(dataDir, ns, age) {
		return nil
	}
	return exportHotSnapshot(eng, ns)
}

func hotSnapshotFresh(dataDir, ns string, age time.Duration) bool {
	age = hotSnapshotAge(age)
	now := time.Now()
	for _, name := range []string{"current.parquet", "current.duckdb"} {
		st, err := os.Stat(filepath.Join(dataDir, ns, "hot", name))
		if err != nil {
			continue
		}
		if now.Sub(st.ModTime()) <= age {
			return true
		}
	}
	return false
}

func hotSnapshotMtimeUnix(dataDir, ns string) int64 {
	var latest int64
	for _, name := range []string{"current.parquet", "current.duckdb"} {
		st, err := os.Stat(filepath.Join(dataDir, ns, "hot", name))
		if err != nil {
			continue
		}
		ms := st.ModTime().UnixNano()
		if ms > latest {
			latest = ms
		}
	}
	return latest
}
