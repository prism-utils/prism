package cluster

import (
	"net/http"
	"net/url"
	"testing"
	"time"
)

func TestProxyTransportPoolingAndTimeout(t *testing.T) {
	t.Setenv("CLUSTER_PROXY_RESPONSE_HEADER_TIMEOUT", "")
	r := NewRouter(map[string]*url.URL{})
	u, err := url.Parse("http://127.0.0.1:9")
	if err != nil {
		t.Fatal(err)
	}
	p := r.proxyFor(u)
	tr, ok := p.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport type %T, want *http.Transport", p.Transport)
	}
	if tr.MaxIdleConns != 100 {
		t.Fatalf("MaxIdleConns = %d, want 100", tr.MaxIdleConns)
	}
	if tr.MaxIdleConnsPerHost != 64 {
		t.Fatalf("MaxIdleConnsPerHost = %d, want 64", tr.MaxIdleConnsPerHost)
	}
	if tr.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 = true, want false")
	}
	if tr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("IdleConnTimeout = %s, want 90s", tr.IdleConnTimeout)
	}
	if tr.ResponseHeaderTimeout != 150*time.Second {
		t.Fatalf("ResponseHeaderTimeout = %s, want 150s", tr.ResponseHeaderTimeout)
	}
}

func TestProxyResponseHeaderTimeoutZeroMeansOff(t *testing.T) {
	t.Setenv("CLUSTER_PROXY_RESPONSE_HEADER_TIMEOUT", "0")
	r := NewRouter(map[string]*url.URL{})
	u, err := url.Parse("http://127.0.0.1:9")
	if err != nil {
		t.Fatal(err)
	}
	p := r.proxyFor(u)
	tr, ok := p.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport type %T, want *http.Transport", p.Transport)
	}
	if tr.ResponseHeaderTimeout != 0 {
		t.Fatalf("ResponseHeaderTimeout = %s, want 0 (off)", tr.ResponseHeaderTimeout)
	}
}
