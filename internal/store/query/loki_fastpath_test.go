package query

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

const fastPathTenant = "user-fastpath-9c2a"

func resetLokiSandboxObservation() {
	lastLokiSandbox.mu.Lock()
	lastLokiSandbox.viewSQL = ""
	lastLokiSandbox.openSet = 0
	lastLokiSandbox.omitMsg = false
	lastLokiSandbox.mu.Unlock()
}

func lokiSandboxWasOpened() bool {
	lastLokiSandbox.mu.Lock()
	defer lastLokiSandbox.mu.Unlock()
	return lastLokiSandbox.viewSQL != ""
}

func TestLokiLabelValuesFastPathDoesNotOpenSandbox(t *testing.T) {
	InvalidateLogsMetaCache("")
	dataDir := t.TempDir()
	eng := engine.New(engine.Config{DataDir: dataDir}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })

	land := func(format string) {
		t.Helper()
		tmp := filepath.Join(t.TempDir(), "chunk.parquet")
		testparquet.WriteLogsRawFile(t, tmp, []testparquet.LogRow{
			{Message: "line", Format: format},
		})
		b, err := os.ReadFile(tmp)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := eng.LandLogWindow(fastPathTenant, "logs-raw", bytes.NewReader(b)); err != nil {
			t.Fatalf("land %s: %v", format, err)
		}
	}
	land("k8s")
	land("none")
	testparquet.PromoteLandedLogsToTier(t, dataDir, fastPathTenant, "logs-raw")

	h := LokiHandler(&LokiConfig{DataDir: dataDir, MaxEntries: 100, Timeout: 30 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)))

	getValues := func(name, selector string) (int, []string) {
		t.Helper()
		resetLokiSandboxObservation()
		u := "/" + fastPathTenant + "/loki/api/v1/label/" + name + "/values"
		if selector != "" {
			u += "?query=" + url.QueryEscape(selector)
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, u, nil)
		req.SetPathValue("ns", fastPathTenant)
		req.SetPathValue("name", name)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var env lokiResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode %s: %v body=%s", name, err, rec.Body.String())
		}
		var vals []string
		if env.Data != nil {
			b, err := json.Marshal(env.Data)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(b, &vals); err != nil {
				t.Fatalf("decode values %s: %v", rec.Body.String(), err)
			}
		}
		return rec.Code, vals
	}

	status, vals := getValues("format", "")
	if status != http.StatusOK {
		t.Fatalf("format values status=%d", status)
	}
	if lokiSandboxWasOpened() {
		t.Fatal("empty-selector format values must not open a DuckDB sandbox")
	}
	got := map[string]bool{}
	for _, v := range vals {
		got[v] = true
	}
	if !got["k8s"] || !got["none"] {
		t.Fatalf("format values = %v, want k8s and none", vals)
	}

	status, vals = getValues("job", "")
	if status != http.StatusOK {
		t.Fatalf("job values status=%d", status)
	}
	if lokiSandboxWasOpened() {
		t.Fatal("job values must not open a DuckDB sandbox")
	}
	if len(vals) != 1 || vals[0] != lokiJobValue {
		t.Fatalf("job values = %v, want [%s]", vals, lokiJobValue)
	}

	status, vals = getValues("format", `{job="prism"}`)
	if status != http.StatusOK {
		t.Fatalf("format values with job selector status=%d", status)
	}
	if lokiSandboxWasOpened() {
		t.Fatal(`{job="prism"} format values must not open a DuckDB sandbox`)
	}
	got = map[string]bool{}
	for _, v := range vals {
		got[v] = true
	}
	if !got["k8s"] || !got["none"] {
		t.Fatalf("format values with job selector = %v, want k8s and none", vals)
	}

	status, _ = getValues("format", `{format="json"}`)
	if status != http.StatusOK {
		t.Fatalf("format matcher status=%d", status)
	}
	if !lokiSandboxWasOpened() {
		t.Fatal("non-indexable selector must still open the sandbox")
	}
}

func TestLokiLabelNamesFastPathDoesNotOpenSandbox(t *testing.T) {
	InvalidateLogsMetaCache("")
	dataDir := t.TempDir()
	eng := engine.New(engine.Config{DataDir: dataDir}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })

	k8sTmp := filepath.Join(t.TempDir(), "k8s.parquet")
	testparquet.WriteLogsRawFile(t, k8sTmp, []testparquet.LogRow{{
		Message:   "cache miss",
		Format:    "k8s",
		Namespace: "user-fknjdouh-apps",
		Pod:       "prism-cache-abc",
		Container: "store",
	}})
	k8sBody, err := os.ReadFile(k8sTmp)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.LandLogWindow(fastPathTenant, "logs-raw", bytes.NewReader(k8sBody)); err != nil {
		t.Fatalf("land k8s: %v", err)
	}
	testparquet.PromoteLandedLogsToTier(t, dataDir, fastPathTenant, "logs-raw")

	sumPath := filepath.Join(dataDir, fastPathTenant, "logs", "logs-summary", "tiers", "L0", "sum.parquet")
	testparquet.WriteLogsSummaryFile(t, sumPath, []testparquet.LogSummaryRow{
		{Template: "t", Count: 1},
	})
	testparquet.PromoteLandedLogsToTier(t, dataDir, fastPathTenant, "logs-summary")

	h := LokiHandler(&LokiConfig{DataDir: dataDir, MaxEntries: 100, Timeout: 30 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)))

	getNames := func(selector string) (int, []string) {
		t.Helper()
		resetLokiSandboxObservation()
		u := "/" + fastPathTenant + "/loki/api/v1/labels"
		if selector != "" {
			u += "?query=" + url.QueryEscape(selector)
		}
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, u, nil)
		req.SetPathValue("ns", fastPathTenant)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var env lokiResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode labels: %v body=%s", err, rec.Body.String())
		}
		var names []string
		if env.Data != nil {
			b, err := json.Marshal(env.Data)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(b, &names); err != nil {
				t.Fatalf("decode names %s: %v", rec.Body.String(), err)
			}
		}
		return rec.Code, names
	}

	status, names := getNames("")
	if status != http.StatusOK {
		t.Fatalf("labels status=%d", status)
	}
	if lokiSandboxWasOpened() {
		t.Fatal("empty-selector /labels must not open a DuckDB sandbox")
	}
	got := map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	for _, want := range []string{"job", "format", "namespace", "pod", "container", "template", "count"} {
		if !got[want] {
			t.Fatalf("missing label %q in %v", want, names)
		}
	}
	if got["message"] {
		t.Fatalf("message is the log line, not a label: %v", names)
	}

	status, names = getNames(`{job="prism"}`)
	if status != http.StatusOK {
		t.Fatalf("labels with job selector status=%d", status)
	}
	if lokiSandboxWasOpened() {
		t.Fatal(`{job="prism"} /labels must not open a DuckDB sandbox`)
	}
	got = map[string]bool{}
	for _, n := range names {
		got[n] = true
	}
	if !got["job"] || !got["format"] {
		t.Fatalf("job-selector names = %v", names)
	}

	status, _ = getNames(`{format="json"}`)
	if status != http.StatusOK {
		t.Fatalf("format matcher labels status=%d", status)
	}
	if !lokiSandboxWasOpened() {
		t.Fatal("non-indexable selector must still open the sandbox")
	}
}
