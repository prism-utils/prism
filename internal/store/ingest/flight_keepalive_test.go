package ingest

import (
	"testing"
	"time"
)

func TestServerKeepaliveEnforcement(t *testing.T) {
	p := serverKeepaliveEnforcement()
	if p.MinTime != 30*time.Second {
		t.Fatalf("MinTime = %s, want 30s", p.MinTime)
	}
	if !p.PermitWithoutStream {
		t.Fatal("PermitWithoutStream = false, want true")
	}
}

func TestServerKeepaliveParams(t *testing.T) {
	p := serverKeepaliveParams()
	if p.Time != 30*time.Second {
		t.Fatalf("Time = %s, want 30s", p.Time)
	}
	if p.Timeout != 10*time.Second {
		t.Fatalf("Timeout = %s, want 10s", p.Timeout)
	}
}
