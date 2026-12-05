package query

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/testparquet"
)

const metricsLabelIndexTenant = "user-mlabel-4e2a"

func TestMetricsLabelIndexSkipsDistinctWhenEnabled(t *testing.T) {
	dataDir := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var rows []testparquet.SegRow
	for i := 0; i < 4; i++ {
		ts := base.Add(time.Duration(i) * 15 * time.Second)
		rows = append(rows,
			testparquet.SegRow{Name: "up", Labels: `job="api",instance="a"`, Value: 1, Ts: ts},
			testparquet.SegRow{Name: "up", Labels: `job="api",instance="b"`, Value: 0, Ts: ts},
			testparquet.SegRow{Name: "http_requests_total", Labels: `job="api"`, Value: float64(i * 10), Ts: ts},
		)
	}
	path := filepath.Join(dataDir, metricsLabelIndexTenant, "tiers", "L0", "seg.parquet")
	testparquet.WriteSegmentRows(t, path, rows)

	var opens atomic.Int32
	h := PromQLHandler(&PromQLConfig{
		DataDir:                 dataDir,
		MaxSamples:              defaultPromQLMaxSamples,
		Timeout:                 defaultPromQLTimeout,
		LookbackDelta:           defaultPromQLLookbackDelta,
		MaxPoints:               defaultPromQLMaxPoints,
		RunJobs:                 false,
		EnableMetricsLabelIndex: true,
		onSandboxOpen:           func() { opens.Add(1) },
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mux := http.NewServeMux()
	for _, p := range PromQLRoutePatterns("") {
		mux.Handle(p, h)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	getJSON := func(path string) (int, apiResponse) {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		var env apiResponse
		if err := json.Unmarshal(body, &env); err != nil {
			t.Fatalf("decode %s: %v body=%s", path, err, body)
		}
		return resp.StatusCode, env
	}

	opens.Store(0)
	status, env := getJSON("/" + metricsLabelIndexTenant + "/api/v1/labels")
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("labels status=%d env=%+v", status, env)
	}
	if n := opens.Load(); n != 0 {
		t.Fatalf("empty match[] /labels opened the sandbox %d times", n)
	}
	var names []string
	b, err := json.Marshal(env.Data)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &names); err != nil {
		t.Fatalf("decode names: %v", err)
	}
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	for _, want := range []string{"__name__", "job", "instance"} {
		if !got[want] {
			t.Fatalf("missing label %q in %v", want, names)
		}
	}

	opens.Store(0)
	status, env = getJSON("/" + metricsLabelIndexTenant + "/api/v1/label/job/values")
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("job values status=%d env=%+v", status, env)
	}
	if n := opens.Load(); n != 0 {
		t.Fatalf("empty match[] job values opened the sandbox %d times", n)
	}
	var vals []string
	b, err = json.Marshal(env.Data)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &vals); err != nil {
		t.Fatalf("decode job values: %v", err)
	}
	if len(vals) != 1 || vals[0] != "api" {
		t.Fatalf("job values = %v, want [api]", vals)
	}

	opens.Store(0)
	status, env = getJSON("/" + metricsLabelIndexTenant + "/api/v1/series?match[]=" + url.QueryEscape("up"))
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("series status=%d env=%+v", status, env)
	}
	if n := opens.Load(); n != 0 {
		t.Fatalf("equality-only /series opened the sandbox %d times", n)
	}
	var series []map[string]string
	b, err = json.Marshal(env.Data)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &series); err != nil {
		t.Fatalf("decode series: %v", err)
	}
	if len(series) != 2 {
		t.Fatalf("up series = %d, want 2: %v", len(series), series)
	}

	opens.Store(0)
	status, env = getJSON("/" + metricsLabelIndexTenant + "/api/v1/label/job/values?match[]=" + url.QueryEscape(`up{job=~"a.*"}`))
	if status != http.StatusOK || env.Status != "success" {
		t.Fatalf("regex values status=%d env=%+v", status, env)
	}
	if opens.Load() == 0 {
		t.Fatal("regexp match[] must fail closed to the DISTINCT sandbox")
	}
}

func TestMetricsLabelIndexDefaultKeepsSandbox(t *testing.T) {
	dataDir := t.TempDir()
	path := filepath.Join(dataDir, metricsLabelIndexTenant, "tiers", "L0", "seg.parquet")
	testparquet.WriteSegmentRows(t, path, []testparquet.SegRow{
		{Name: "up", Labels: `job="api"`, Value: 1, Ts: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
	})
	var opens atomic.Int32
	h := PromQLHandler(&PromQLConfig{
		DataDir:       dataDir,
		MaxSamples:    defaultPromQLMaxSamples,
		Timeout:       defaultPromQLTimeout,
		LookbackDelta: defaultPromQLLookbackDelta,
		MaxPoints:     defaultPromQLMaxPoints,
		RunJobs:       false,
		onSandboxOpen: func() { opens.Add(1) },
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mux := http.NewServeMux()
	for _, p := range PromQLRoutePatterns("") {
		mux.Handle(p, h)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet,
		srv.URL+"/"+metricsLabelIndexTenant+"/api/v1/labels", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	if opens.Load() == 0 {
		t.Fatal("default-off index must still use today's DISTINCT sandbox")
	}
}
