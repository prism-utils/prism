package engine

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/testparquet"
	"go.uber.org/goleak"
)

func TestOpenTenantQueryHandleMaxOpenOne(t *testing.T) {
	e, _ := testEngine(t, time.Unix(1_700_000_000, 0).UTC(), time.Hour)
	ingestOneWindow(t, e, testTenant)
	te, err := e.open(testTenant)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if te.query == nil {
		t.Fatal("query handle missing")
	}
	if te.query.Stats().MaxOpenConnections != 1 {
		t.Fatalf("query MaxOpenConns=%d want 1", te.query.Stats().MaxOpenConnections)
	}
	if te.db.Stats().MaxOpenConnections != 1 {
		t.Fatalf("ingest MaxOpenConns=%d want 1", te.db.Stats().MaxOpenConnections)
	}
	if te.snap.Stats().MaxOpenConnections != 1 {
		t.Fatalf("snap MaxOpenConns=%d want 1", te.snap.Stats().MaxOpenConnections)
	}
}

func TestWithQuerySeesIngestWithoutSnapshot(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC()
	e, _ := testEngine(t, start, time.Hour)
	ingestOneWindow(t, e, testTenant)
	var n int
	if err := e.WithQuery(testTenant, func(db *sql.DB) error {
		return db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+hotCurrentTable).Scan(&n)
	}); err != nil {
		t.Fatalf("WithQuery: %v", err)
	}
	if n != 1 {
		t.Fatalf("live hot_current count=%d want 1", n)
	}
}

func TestFlushCopyDoesNotBlockIngest(t *testing.T) {
	defer goleak.VerifyNone(t)

	start := time.Unix(1_700_000_000, 0).UTC()
	clk := start
	e := New(Config{DataDir: t.TempDir(), HotWindow: 10 * time.Minute}, func() time.Time { return clk })
	defer func() { _ = e.Close() }()

	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 1, TimestampMs: 0},
	})
	if _, err := e.Ingest(testTenant, readFile(t, path)); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	clk = start.Add(10 * time.Minute)

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unlock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() {
		flushCopyBarrier = nil
		unlock()
	})
	flushCopyBarrier = func() {
		close(entered)
		<-release
	}

	flushDone := make(chan error, 1)
	go func() { flushDone <- e.FlushDue() }()

	select {
	case <-entered:
	case err := <-flushDone:
		t.Fatalf("flush returned before COPY barrier: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not reach COPY barrier")
	}

	path2 := testparquet.WriteWindow(t, t.TempDir(), "w2.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 2, TimestampMs: 0},
	})
	ingested := make(chan error, 1)
	go func() {
		_, err := e.Ingest(testTenant, readFile(t, path2))
		ingested <- err
	}()

	select {
	case err := <-ingested:
		if err != nil {
			t.Fatalf("ingest during L0 COPY: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ingest blocked behind L0 COPY")
	}

	unlock()
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not finish after COPY barrier release")
	}
}
