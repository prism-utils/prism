package ingest_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/prism-utils/prism/internal/store/engine"
	"github.com/prism-utils/prism/internal/store/ingest"
	"github.com/prism-utils/prism/internal/store/testparquet"
)

func idempotencyServer(t *testing.T, enable bool) (*httptest.Server, *engine.Engine) {
	t.Helper()
	eng := engine.New(engine.Config{
		DataDir:           t.TempDir(),
		HotWindow:         time.Hour,
		EnableIdempotency: enable,
	}, time.Now)
	t.Cleanup(func() { _ = eng.Close() })
	cfg := ingest.Config{
		AllowedArtifacts: []string{"metrics-raw"},
		MaxBodyBytes:     1 << 20,
		AuthMode:         ingest.AuthNone,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.Handle(ingest.IngestRoutePattern(""), ingest.Handler(&cfg, eng, logger))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, eng
}

func parquetWindowBytes(t *testing.T) []byte {
	t.Helper()
	path := testparquet.WriteWindow(t, t.TempDir(), "w.parquet", []testparquet.Row{
		{Name: "up", Labels: "{}", Value: 1, TimestampMs: 0},
	})
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func postIngest(t *testing.T, srv *httptest.Server, body []byte, headers map[string]string) *http.Response {
	t.Helper()
	req := newIngestReq(t, ingestURL(srv.URL, "", testTenant, "metrics-raw"), bytes.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return doIngestReq(t, req)
}

func TestIngestIdempotencyKeySkipsDuplicateWhenEnabled(t *testing.T) {
	srv, eng := idempotencyServer(t, true)
	body := parquetWindowBytes(t)
	headers := map[string]string{"Idempotency-Key": "win-1"}

	resp := postIngest(t, srv, body, headers)
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first status = %d, want 204", resp.StatusCode)
	}
	resp2 := postIngest(t, srv, body, headers)
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("replay status = %d, want 204", resp2.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 1 {
		t.Fatalf("hot rows = %d, want 1 (replay must not insert)", c)
	}
}

func TestIngestPrismIdempotencyHeader(t *testing.T) {
	srv, eng := idempotencyServer(t, true)
	body := parquetWindowBytes(t)
	headers := map[string]string{"X-Prism-Idempotency-Key": "win-prism"}

	resp := postIngest(t, srv, body, headers)
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first status = %d, want 204", resp.StatusCode)
	}
	resp2 := postIngest(t, srv, body, headers)
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("replay status = %d, want 204", resp2.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 1 {
		t.Fatalf("hot rows = %d, want 1", c)
	}
}

func TestIngestIdempotencyDisabledStillDoubles(t *testing.T) {
	srv, eng := idempotencyServer(t, false)
	body := parquetWindowBytes(t)
	headers := map[string]string{"Idempotency-Key": "win-1"}

	resp := postIngest(t, srv, body, headers)
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first status = %d, want 204", resp.StatusCode)
	}
	resp2 := postIngest(t, srv, body, headers)
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("second status = %d, want 204", resp2.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 2 {
		t.Fatalf("hot rows = %d, want 2 (flag off is insert-always)", c)
	}
}

func TestIngestIdempotencyEnabledWithoutHeaderDoubles(t *testing.T) {
	srv, eng := idempotencyServer(t, true)
	body := parquetWindowBytes(t)

	resp := postIngest(t, srv, body, nil)
	defer closeResp(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("first status = %d, want 204", resp.StatusCode)
	}
	resp2 := postIngest(t, srv, body, nil)
	defer closeResp(t, resp2)
	if resp2.StatusCode != http.StatusNoContent {
		t.Fatalf("second status = %d, want 204", resp2.StatusCode)
	}
	if c, _ := eng.HotRowCount(testTenant); c != 2 {
		t.Fatalf("hot rows = %d, want 2 (no header is insert-always)", c)
	}
}
