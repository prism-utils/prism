package release_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDesignDocumentsGatedInternalPprof(t *testing.T) {
	t.Parallel()
	text := string(readRepo(t, "docs", "DESIGN.md"))
	require.Contains(t, strings.ToLower(text), "pprof")
	require.Contains(t, text, "/debug/pprof")
	require.Contains(t, strings.ToLower(text), "prism_pprof_enabled")

	lower := strings.ToLower(text)
	idx := 0
	for {
		i := strings.Index(lower[idx:], "pprof")
		if i < 0 {
			break
		}
		at := idx + i
		start := at - 160
		if start < 0 {
			start = 0
		}
		end := at + 160
		if end > len(lower) {
			end = len(lower)
		}
		window := lower[start:end]
		gated := strings.Contains(window, "off by default") ||
			strings.Contains(window, "internal listener") ||
			(strings.Contains(window, "never") && strings.Contains(window, "public"))
		require.Truef(t, gated, "pprof mention at byte %d is not marked gated/internal: %q", at, window)
		idx = at + 5
	}
}
