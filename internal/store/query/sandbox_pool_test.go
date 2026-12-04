package query

import (
	"context"
	"testing"

	"go.uber.org/goleak"
)

func TestSandboxPoolBootstrapDoesNotLeakConnectors(t *testing.T) {
	t.Cleanup(func() {
		globalSandboxPool.drain()
		goleak.VerifyNone(t)
	})

	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.SandboxPoolMode = "bootstrap"
		c.DisableSingleflight = true
	})

	target := rangeURL(srv.URL, `up`)
	if code := flightGet(t, context.Background(), target); code != 200 {
		t.Fatalf("first status=%d want 200", code)
	}
	if code := flightGet(t, context.Background(), target); code != 200 {
		t.Fatalf("second status=%d want 200", code)
	}
}

func TestSandboxPoolSQLStaysIsolated(t *testing.T) {
	t.Cleanup(func() {
		globalSandboxPool.drain()
		goleak.VerifyNone(t)
	})

	dataDirA, engA := bindSQLFixture(t)
	srv := bindSQLServer(t, dataDirA, engA, func(c *SQLConfig) {
		c.SandboxPoolMode = "bootstrap"
		c.RunJobs = false
	})
	code, out := bindExecSQL(t, srv, bindTenant, "SELECT 1 AS x")
	if code != 200 {
		t.Fatalf("status=%d want 200", code)
	}
	if out.RowCount != 1 {
		t.Fatalf("row_count=%d want 1", out.RowCount)
	}
	code, _ = bindExecSQL(t, srv, bindTenant, "SELECT 1 AS x")
	if code != 200 {
		t.Fatalf("second status=%d want 200", code)
	}
}
