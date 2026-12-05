package query

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	duckdb "github.com/marcboeker/go-duckdb/v2"
	"github.com/prism-utils/prism/internal/store/metrics"
)

type pooledSandbox struct {
	connector *duckdb.Connector
	db        *sql.DB
}

type sandboxBootstrapPool struct {
	mu   sync.Mutex
	idle []*pooledSandbox
}

// Idle entries have LOAD parquet only and no tenant directories. A connector
// that has been locked is never returned to idle.
var globalSandboxPool sandboxBootstrapPool

func sandboxPoolEnabled(mode, role string) bool {
	if role == metrics.RoleSQL {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(mode), "bootstrap")
}

const maxIdleBootstrap = 2

func openPooledSandbox(ctx context.Context, tenantRoot string, limits sandboxLimits, role string) (*sql.Conn, func(), error) {
	boot, err := globalSandboxPool.take(ctx, limits)
	if err != nil {
		return nil, nil, err
	}
	metrics.DuckDBOpen(role)
	conn, err := boot.db.Conn(ctx)
	if err != nil {
		boot.close()
		metrics.DuckDBClose(role)
		return nil, nil, fmt.Errorf("query: sandbox conn: %w", err)
	}
	if err := applySandboxDirs(ctx, conn, tenantRoot, limits); err != nil {
		_ = conn.Close()
		boot.close()
		metrics.DuckDBClose(role)
		return nil, nil, err
	}
	cleanup := func() {
		_ = conn.Close()
		boot.close()
		metrics.DuckDBClose(role)
		replenishBootstrap(context.WithoutCancel(ctx), limits)
	}
	return conn, cleanup, nil
}

func replenishBootstrap(ctx context.Context, limits sandboxLimits) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	next, err := newBootstrapSandbox(ctx, limits)
	cancel()
	if err != nil {
		return
	}
	globalSandboxPool.putUnlocked(next)
}

func (p *sandboxBootstrapPool) take(ctx context.Context, limits sandboxLimits) (*pooledSandbox, error) {
	p.mu.Lock()
	if n := len(p.idle); n > 0 {
		boot := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return boot, nil
	}
	p.mu.Unlock()
	return newBootstrapSandbox(ctx, limits)
}

func (p *sandboxBootstrapPool) putUnlocked(b *pooledSandbox) {
	if b == nil {
		return
	}
	p.mu.Lock()
	if len(p.idle) >= maxIdleBootstrap {
		p.mu.Unlock()
		b.close()
		return
	}
	p.idle = append(p.idle, b)
	p.mu.Unlock()
}

func (p *sandboxBootstrapPool) drain() {
	p.mu.Lock()
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, b := range idle {
		b.close()
	}
}

func newBootstrapSandbox(ctx context.Context, limits sandboxLimits) (*pooledSandbox, error) {
	connector, err := duckdb.NewConnector(":memory:", nil)
	if err != nil {
		return nil, fmt.Errorf("query: duckdb connector: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		_ = connector.Close()
		return nil, fmt.Errorf("query: sandbox conn: %w", err)
	}
	if err := applySandboxLoad(ctx, conn, limits); err != nil {
		_ = conn.Close()
		_ = db.Close()
		_ = connector.Close()
		return nil, err
	}
	_ = conn.Close()
	return &pooledSandbox{connector: connector, db: db}, nil
}

func (b *pooledSandbox) close() {
	if b == nil {
		return
	}
	if b.db != nil {
		_ = b.db.Close()
	}
	if b.connector != nil {
		_ = b.connector.Close()
	}
}

func applySandboxLoad(ctx context.Context, conn *sql.Conn, limits sandboxLimits) error {
	var steps []string
	if limits.Threads > 0 {
		steps = append(steps, fmt.Sprintf("SET threads=%d", limits.Threads))
	}
	if limits.MemoryLimit != "" {
		steps = append(steps, fmt.Sprintf("SET memory_limit='%s'", escapeSQLLiteral(limits.MemoryLimit)))
	}
	steps = append(steps,
		"SET max_temp_directory_size='0B'",
		"LOAD parquet",
	)
	for _, q := range steps {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("query: sandbox bootstrap: %w", err)
		}
	}
	return nil
}
