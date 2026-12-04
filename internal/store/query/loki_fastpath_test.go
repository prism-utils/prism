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
