package pprofhttp

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestOpenDisabledReturnsNoListener(t *testing.T) {
	t.Parallel()
	ln, srv, err := Open(context.Background(), false, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Open(disabled): %v", err)
	}
	if ln != nil || srv != nil {
		t.Fatalf("disabled Open returned listener=%v server=%v, want nil nil", ln, srv)
	}
}

func TestOpenEnabledServesPprofIndex(t *testing.T) {
	t.Parallel()
	ln, srv, err := Open(context.Background(), true, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Open(enabled): %v", err)
	}
	if ln == nil || srv == nil {
		t.Fatal("enabled Open returned nil listener or server")
	}
	t.Cleanup(func() {
		_ = srv.Shutdown(context.Background())
		_ = ln.Close()
	})
	go func() { _ = srv.Serve(ln) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+"/debug/pprof/", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /debug/pprof/ = %d, want 200", resp.StatusCode)
	}
	if len(body) == 0 {
		t.Fatal("pprof index body is empty")
	}
}

func TestOpenDisabledLeavesAddrFree(t *testing.T) {
	t.Parallel()
	probe, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	ln, srv, err := Open(context.Background(), false, addr)
	if err != nil {
		t.Fatal(err)
	}
	if ln != nil || srv != nil {
		t.Fatal("disabled Open bound a listener")
	}
	taken, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatalf("addr %s should be free when pprof is off: %v", addr, err)
	}
	_ = taken.Close()
}
