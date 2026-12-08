package query_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/duckdbmem"
	"github.com/prism-utils/prism/internal/store/query"
	"github.com/prism-utils/prism/internal/store/testparquet"
	"github.com/stretchr/testify/require"
)

func TestSQLHandlerReturns429WhenEphemeralSlotHeld(t *testing.T) {
	t.Cleanup(func() { duckdbmem.Install(nil) })
	duckdbmem.Install(duckdbmem.NewGate(1))
	held, err := duckdbmem.Acquire(context.Background())
	require.NoError(t, err)
	t.Cleanup(held)

	dataDir, eng := twoTenantFixture(t)
	seedTenantMetrics(t, eng, dataDir, tenantSQLA, []testparquet.Row{{
		Name: "up", Labels: `{"job":"a"}`, Value: 1, TimestampMs: 0,
	}})

	cfg := sqlConfig(dataDir, func(c *query.SQLConfig) {
		c.Timeout = 80 * time.Millisecond
		c.MemoryLimit = "32MB"
		c.Threads = 1
		c.RunJobs = false
	})
	srv := testSQLServer(t, dataDir, cfg, eng)

	resp := postSQL(t, sqlURL(srv.URL, tenantSQLA), `{"sql":"SELECT 1"}`)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.Equal(t, "1", resp.Header.Get("Retry-After"))
}
