package flight

import (
	"testing"
	"time"
)

func TestClientKeepaliveParams(t *testing.T) {
	p := clientKeepalive()
	if p.Time != 30*time.Second {
		t.Fatalf("Time = %s, want 30s", p.Time)
	}
	if p.Timeout != 10*time.Second {
		t.Fatalf("Timeout = %s, want 10s", p.Timeout)
	}
	if !p.PermitWithoutStream {
		t.Fatal("PermitWithoutStream = false, want true")
	}
}
