package duckdbmem

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGate_secondWaiterTimesOutWithErrBusy(t *testing.T) {
	g := NewGate(1)
	ctx := context.Background()
	release, err := g.Acquire(ctx)
	require.NoError(t, err)

	wait, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, err = g.Acquire(wait)
	require.ErrorIs(t, err, ErrBusy)

	release()
	release2, err := g.Acquire(context.Background())
	require.NoError(t, err)
	release2()
}

func TestGate_serializesTwoAcquires(t *testing.T) {
	g := NewGate(1)
	var overlap atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := g.Acquire(context.Background())
			require.NoError(t, err)
			n := overlap.Add(1)
			for {
				cur := peak.Load()
				if n <= cur || peak.CompareAndSwap(cur, n) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			overlap.Add(-1)
			release()
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), peak.Load())
}

func TestInstallNilAllowsUnlimited(t *testing.T) {
	t.Cleanup(func() { Install(nil) })
	Install(nil)
	release, err := Acquire(context.Background())
	require.NoError(t, err)
	release2, err := Acquire(context.Background())
	require.NoError(t, err)
	release()
	release2()
}
