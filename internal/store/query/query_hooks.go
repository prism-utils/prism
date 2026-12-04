package query

import (
	"github.com/prism-utils/prism/internal/store/engine"
)

// listLogSegments is the log-file listing used by the /sql sandbox. Tests
// replace it to prove unused views do not Stat tenant log parquet.
var listLogSegments = listLogSegmentFiles

func defaultExportHotSnapshot(eng *engine.Engine, tenant string) error {
	if eng == nil {
		return nil
	}
	return eng.ExportHotSnapshot(tenant)
}

// exportHotSnapshot is the writer snapshot flush used on query. Tests replace
// it to count ExportHotSnapshot calls.
var exportHotSnapshot = defaultExportHotSnapshot
