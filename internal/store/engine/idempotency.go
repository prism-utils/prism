package engine

import (
	"sync"
	"time"
)

const maxIdempotencyKeys = 4096

type idempotencyState struct {
	mu   sync.Mutex
	keys map[string]time.Time
}

// RecallIngestKey reports whether tenant+key already landed successfully
// inside the current hot window. A missing key, a disabled flag, or an
// expired entry is not a replay.
func (e *Engine) RecallIngestKey(tenant, key string) bool {
	if !e.cfg.EnableIdempotency || key == "" {
		return false
	}
	st := e.idempotencyFor(tenant)
	now := e.clock()
	st.mu.Lock()
	defer st.mu.Unlock()
	st.prune(now, e.cfg.HotWindow)
	at, ok := st.keys[key]
	if !ok {
		return false
	}
	return now.Before(at.Add(e.cfg.HotWindow))
}

// RememberIngestKey records a successful ingest so a later request with the
// same tenant+key can be treated as a replay. No-op when the flag is off or
// the key is empty.
func (e *Engine) RememberIngestKey(tenant, key string) {
	if !e.cfg.EnableIdempotency || key == "" {
		return
	}
	st := e.idempotencyFor(tenant)
	now := e.clock()
	st.mu.Lock()
	defer st.mu.Unlock()
	st.prune(now, e.cfg.HotWindow)
	if st.keys == nil {
		st.keys = make(map[string]time.Time)
	}
	st.keys[key] = now
	st.evictOldest()
}

func (e *Engine) idempotencyFor(tenant string) *idempotencyState {
	if v, ok := e.idem.Load(tenant); ok {
		return v.(*idempotencyState)
	}
	st := &idempotencyState{keys: make(map[string]time.Time)}
	actual, _ := e.idem.LoadOrStore(tenant, st)
	return actual.(*idempotencyState)
}

func (s *idempotencyState) prune(now time.Time, window time.Duration) {
	if window <= 0 {
		return
	}
	for k, at := range s.keys {
		if !now.Before(at.Add(window)) {
			delete(s.keys, k)
		}
	}
}

func (s *idempotencyState) evictOldest() {
	for len(s.keys) > maxIdempotencyKeys {
		var oldestKey string
		var oldestAt time.Time
		first := true
		for k, at := range s.keys {
			if first || at.Before(oldestAt) {
				oldestKey = k
				oldestAt = at
				first = false
			}
		}
		delete(s.keys, oldestKey)
	}
}
