// Package e2e — Arrow Flight transport round-trip: a pipeline encodes windows
// as Arrow IPC and ships them via the flight output (DoPut) to a `prism collect`
// Flight receiver, which persists them as time-range-named Parquet. This proves
// the columnar wire path end to end without a row-by-row re-parse on the server.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/collect"
	"github.com/prism-utils/prism/internal/component"
	"github.com/prism-utils/prism/internal/components"
	"github.com/prism-utils/prism/internal/config"
	"github.com/prism-utils/prism/internal/obs"
	"github.com/prism-utils/prism/internal/pipeline"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// flightShutdownOK is true when Run returned a clean cancel, including a
// gRPC codes.Canceled from a DoPut that was in flight when the context died.
func flightShutdownOK(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return true
	}
	return status.Code(err) == codes.Canceled
}

const flightConfig = `
pipelines:
  - name: metrics
    input:
      type: prometheus
      options: { targets: ["${PRISM_METRICS_URL}"], interval: "40ms" }
    parser: { type: prometheus }
    buffer: { max_rows: 1 }
    branches:
      - name: wire
        encoder: { type: arrow }
        output: { type: flight, options: { addr: "${PRISM_FLIGHT_ADDR}" } }
`

// TestE2E_FlightToParquet stands up the receiver, runs the pipeline against a
// fake Prometheus target, and asserts the Flight-delivered window lands as a
// range-named Parquet file with the scraped rows intact.
func TestE2E_FlightToParquet(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(metricsExposition))
	}))
	defer srv.Close()

	ingest := t.TempDir()
	logger := obs.NewLogger(os.Stderr, 0)
	receiver, err := collect.NewServer(ingest, logger)
	if err != nil {
		t.Fatalf("collect.NewServer: %v", err)
	}
	recCtx, recCancel := context.WithCancel(context.Background())
	defer recCancel()
	boundCh := make(chan string, 1)
	recDone := make(chan error, 1)
	go func() {
		recDone <- receiver.Serve(recCtx, "127.0.0.1:0", func(bound string) { boundCh <- bound })
	}()

	var bound string
	select {
	case bound = <-boundCh:
	case <-time.After(5 * time.Second):
		t.Fatal("receiver did not bind within timeout")
	}

	t.Setenv("PRISM_METRICS_URL", srv.URL)
	t.Setenv("PRISM_FLIGHT_ADDR", bound)

	cfg, err := config.LoadConfig(strings.NewReader(flightConfig))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	reg, err := components.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	set, err := pipeline.Build(cfg, reg, component.Settings{Logger: logger})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- set.Run(ctx, obs.NewHost(logger)) }()

	waitForFiles(t, ingest, ".parquet")

	cancel()
	select {
	case err := <-done:
		if !flightShutdownOK(err) {
			t.Errorf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
	recCancel()
	select {
	case err := <-recDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("receiver: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receiver did not stop after cancel")
	}

	newest := newestFile(t, ingest, ".parquet")
	assertParquetRows(t, newest, 3) // exposition samples + synthetic scrape `up`
	assertRangeName(t, newest, "metrics", "wire")
	if strings.Contains(filepath.Base(newest), "unknown") {
		t.Fatalf("descriptor provenance lost: %s", filepath.Base(newest))
	}
}

func TestFlightShutdownOK_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		ok   bool
	}{
		{name: "nil", ok: true},
		{name: "context canceled", err: context.Canceled, ok: true},
		{name: "wrapped context canceled", err: fmt.Errorf("pipeline: %w", context.Canceled), ok: true},
		{name: "grpc canceled", err: status.Error(codes.Canceled, "context canceled"), ok: true},
		{name: "wrapped grpc canceled", err: fmt.Errorf("output/flight: ack: %w", status.Error(codes.Canceled, "context canceled")), ok: true},
		{name: "other", err: errors.New("boom")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := flightShutdownOK(tc.err); got != tc.ok {
				t.Fatalf("flightShutdownOK(%v) = %v, want %v", tc.err, got, tc.ok)
			}
		})
	}
}
