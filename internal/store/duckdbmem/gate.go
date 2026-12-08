package duckdbmem

import (
	"context"
	"errors"
	"sync"
	"time"
)

// AcquireWait is how long an extra DuckDB caller parks before ErrBusy.
const AcquireWait = 15 * time.Second

// ErrBusy is returned when the extra DuckDB slot is held past the wait.
var ErrBusy = errors.New("ephemeral duckdb busy")

// Gate admits at most n extra DuckDB instances (sql sandbox, COUNT DISTINCT,
// merge, rollup) at a time.
type Gate struct {
	sem chan struct{}
}

// NewGate builds a semaphore of size n (minimum 1).
func NewGate(n int) *Gate {
	if n < 1 {
		n = 1
	}
	return &Gate{sem: make(chan struct{}, n)}
}

// Acquire takes a slot. The returned func releases it once. A timed-out or
// canceled ctx returns ErrBusy without taking a slot.
func (g *Gate) Acquire(ctx context.Context) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	select {
	case g.sem <- struct{}{}:
		return g.releaser(), nil
	default:
	}
	select {
	case g.sem <- struct{}{}:
		return g.releaser(), nil
	case <-ctx.Done():
		return func() {}, ErrBusy
	}
}

func (g *Gate) releaser() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			select {
			case <-g.sem:
			default:
			}
		})
	}
}

var (
	processMu sync.RWMutex
	process   *Gate
)

// Install sets the process-wide extra-DuckDB gate. Nil disables the cap
// (tests that overlap sandboxes). Production installs NewGate(1).
func Install(g *Gate) {
	processMu.Lock()
	process = g
	processMu.Unlock()
}

// Acquire takes the process extra-DuckDB slot. A nil process gate is a no-op.
func Acquire(ctx context.Context) (func(), error) {
	processMu.RLock()
	g := process
	processMu.RUnlock()
	return g.Acquire(ctx)
}
