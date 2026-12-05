// Package httpx builds HTTP client transports that keep DefaultTransport
// pooling when a caller overlays TLS.
package httpx

import (
	"crypto/tls"
	"net/http"
)

const idleConnsPerHost = 64

// ClientTransport clones http.DefaultTransport, overlays tlsCfg, installs a
// TLS session cache, and leaves HTTP/2 off so large ingest POSTs stay on
// HTTP/1.1 keep-alive. A nil tlsCfg still returns a pooled clone.
func ClientTransport(tlsCfg *tls.Config) *http.Transport {
	var t *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		t = base.Clone()
	} else {
		t = &http.Transport{}
	}
	t.ForceAttemptHTTP2 = false
	if t.MaxIdleConnsPerHost <= 2 {
		t.MaxIdleConnsPerHost = idleConnsPerHost
	}
	if tlsCfg != nil {
		cfg := tlsCfg.Clone()
		cfg.ClientSessionCache = tls.NewLRUClientSessionCache(64)
		t.TLSClientConfig = cfg
	}
	return t
}
