// Package pprofhttp serves /debug/pprof on a dedicated listener.
// It is never mounted on the public ingest or query mux.
package pprofhttp

import (
	"context"
	"net"
	"net/http"
	"net/http/pprof"
	"time"
)

// DefaultAddr is loopback-only so a public Service cannot reach pprof
// without an explicit pod-network port-forward.
const DefaultAddr = "127.0.0.1:6060"

// Mux returns a private ServeMux with the standard pprof handlers.
func Mux() *http.ServeMux {
	m := http.NewServeMux()
	m.HandleFunc("/debug/pprof/", pprof.Index)
	m.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	m.HandleFunc("/debug/pprof/profile", pprof.Profile)
	m.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	m.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return m
}

// Open binds addr when enabled. Disabled returns (nil, nil, nil) and
// does not listen.
func Open(ctx context.Context, enabled bool, addr string) (net.Listener, *http.Server, error) {
	if !enabled {
		return nil, nil, nil
	}
	if addr == "" {
		addr = DefaultAddr
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           Mux(),
		ReadHeaderTimeout: 15 * time.Second,
	}
	return ln, srv, nil
}
