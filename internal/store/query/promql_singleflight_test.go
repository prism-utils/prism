package query

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/httperr"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func TestPromQLIdenticalQueryRangeSharesSandbox(t *testing.T) {
	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)
	var opens atomic.Int64
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.onSandboxOpen = func() { opens.Add(1) }
	})

	target := rangeURL(srv.URL, `up`)
	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes <- flightGet(t, context.Background(), target)
		}()
	}
	wg.Wait()
	close(codes)
	for code := range codes {
		if code != http.StatusOK {
			t.Fatalf("status=%d want 200", code)
		}
	}
	if n := opens.Load(); n != 1 {
		t.Fatalf("sandbox opens=%d want 1 for identical query_range", n)
	}
}

func TestPromQLCancelledWaiterDoesNotFailLeader(t *testing.T) {
	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)

	entered := make(chan struct{})
	release := make(chan struct{})
	joined := make(chan struct{})
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.onSandboxOpen = func() {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		}
		c.onFlightJoin = func() {
			select {
			case <-joined:
			default:
				close(joined)
			}
		}
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	target := rangeURL(srv.URL, `up`)
	leaderCode := make(chan int, 1)
	waiterCode := make(chan int, 1)

	go func() {
		leaderCode <- flightGet(t, context.Background(), target)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not enter sandbox open")
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		waiterCode <- flightGet(t, ctx, target)
	}()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not join in-flight query")
	}
	cancel()
	select {
	case code := <-waiterCode:
		if code != httperr.StatusClientClosed {
			t.Fatalf("waiter status=%d want %d", code, httperr.StatusClientClosed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not return after cancel")
	}
	close(release)
	select {
	case code := <-leaderCode:
		if code != http.StatusOK {
			t.Fatalf("leader status=%d want 200", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not finish")
	}
}

func TestPromQLSingleflightKillSwitchOpensTwice(t *testing.T) {
	dataDir := t.TempDir()
	seedFlightMetrics(t, dataDir)
	var opens atomic.Int64
	srv := flightPromServer(t, dataDir, func(c *PromQLConfig) {
		c.DisableSingleflight = true
		c.onSandboxOpen = func() { opens.Add(1) }
	})

	target := rangeURL(srv.URL, `up`)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if code := flightGet(t, context.Background(), target); code != http.StatusOK {
				t.Errorf("status=%d want 200", code)
			}
		}()
	}
	wg.Wait()
	if n := opens.Load(); n != 2 {
		t.Fatalf("sandbox opens=%d want 2 when singleflight is disabled", n)
	}
}

func seedFlightMetrics(t *testing.T, dataDir string) {
	t.Helper()
	path := filepath.Join(dataDir, flightTenant, "tiers", "L0", "seg.parquet")
	testparquet.WriteSegmentRows(t, path, []testparquet.SegRow{
		{Name: "up", Labels: `job="api"`, Value: 1, Ts: flightBase},
		{Name: "up", Labels: `job="api"`, Value: 1, Ts: flightBase.Add(15 * time.Second)},
	})
}

func flightPromServer(t *testing.T, dataDir string, opt func(*PromQLConfig)) *httptest.Server {
	t.Helper()
	cfg := &PromQLConfig{
		DataDir:       dataDir,
		MaxSamples:    50_000_000,
		Timeout:       30 * time.Second,
		LookbackDelta: 5 * time.Minute,
		MaxPoints:     11_000,
		RunJobs:       false,
	}
	if opt != nil {
		opt(cfg)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := PromQLHandler(cfg, nil, logger)
	mux := http.NewServeMux()
	for _, p := range PromQLRoutePatterns("") {
		mux.Handle(p, h)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func rangeURL(base, expr string) string {
	start := flightBase.Unix()
	end := flightBase.Add(30 * time.Second).Unix()
	return base + "/" + flightTenant + "/api/v1/query_range?query=" + url.QueryEscape(expr) +
		"&start=" + itoa64(start) + "&end=" + itoa64(end) + "&step=15s"
}

func flightGet(t *testing.T, ctx context.Context, target string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		t.Errorf("request: %v", err)
		return 0
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return httperr.StatusClientClosed
		}
		t.Errorf("do: %v", err)
		return 0
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	u := uint64(n)
	if n < 0 {
		u = uint64(-n)
	}
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	if n < 0 {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
