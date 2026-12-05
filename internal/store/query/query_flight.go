package query

import (
	"context"
	"sync"
	"time"
)

type flightCall struct {
	done chan struct{}
	data any
	err  *apiError
}

type queryFlight struct {
	mu sync.Mutex
	in map[string]*flightCall
}

func newQueryFlight() *queryFlight {
	return &queryFlight{in: map[string]*flightCall{}}
}

func (f *queryFlight) do(ctx context.Context, key string, onJoin func(), fn func(context.Context) (any, *apiError)) (any, *apiError) {
	f.mu.Lock()
	if c, ok := f.in[key]; ok {
		f.mu.Unlock()
		if onJoin != nil {
			onJoin()
		}
		return waitFlight(ctx, c)
	}
	c := &flightCall{done: make(chan struct{})}
	f.in[key] = c
	f.mu.Unlock()

	go func() {
		// Detach cancel from the caller so a cancelled waiter cannot abort siblings.
		workCtx := context.WithoutCancel(ctx)
		var cancel context.CancelFunc
		if dl, ok := ctx.Deadline(); ok {
			workCtx, cancel = context.WithDeadline(workCtx, dl)
		}
		c.data, c.err = fn(workCtx)
		if cancel != nil {
			cancel()
		}
		f.mu.Lock()
		delete(f.in, key)
		f.mu.Unlock()
		close(c.done)
	}()
	return waitFlight(ctx, c)
}

func waitFlight(ctx context.Context, c *flightCall) (any, *apiError) {
	select {
	case <-ctx.Done():
		return nil, execError(ctx.Err())
	case <-c.done:
		if ctx.Err() != nil {
			return nil, execError(ctx.Err())
		}
		return c.data, c.err
	}
}

type cachedResult struct {
	data  any
	until time.Time
}

type resultCache struct {
	mu    sync.Mutex
	items map[string]cachedResult
}

func newResultCache() *resultCache {
	return &resultCache{items: map[string]cachedResult{}}
}

func (c *resultCache) get(key string, now time.Time) (any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	item, ok := c.items[key]
	if !ok || !now.Before(item.until) {
		if ok {
			delete(c.items, key)
		}
		return nil, false
	}
	return item.data, true
}

func (c *resultCache) put(key string, data any, ttl time.Duration, now time.Time) {
	if ttl <= 0 || data == nil {
		return
	}
	c.mu.Lock()
	c.items[key] = cachedResult{data: data, until: now.Add(ttl)}
	c.mu.Unlock()
}
