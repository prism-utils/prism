package metrics_test

import (
	"testing"

	"github.com/prism-utils/prism/internal/store/metrics"
)

func TestRecordIngestDropIncrementsReason(t *testing.T) {
	reg := metrics.New(enabledConfig())
	reg.RecordIngestDrop("series")
	reg.RecordIngestDrop("series")
	reg.RecordIngestDrop("bytes")
	body := scrape(t, reg)
	assertContains(t, body,
		`prism_store_ingest_dropped_total{reason="series"} 2`,
		`prism_store_ingest_dropped_total{reason="bytes"} 1`,
	)
}

func TestRecordIngestDropNoopWhenDisabled(t *testing.T) {
	reg := metrics.New(metrics.Config{Enabled: false})
	reg.RecordIngestDrop("series")
}
