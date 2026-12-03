package release_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDesignMarksPprofAsNotImplemented(t *testing.T) {
	t.Parallel()
	text := string(readRepo(t, "docs", "DESIGN.md"))
	require.Contains(t, strings.ToLower(text), "pprof")

	lower := strings.ToLower(text)
	idx := 0
	for {
		i := strings.Index(lower[idx:], "pprof")
		if i < 0 {
			break
		}
		at := idx + i
		start := at - 120
		if start < 0 {
			start = 0
		}
		end := at + 120
		if end > len(lower) {
			end = len(lower)
		}
		window := lower[start:end]
		require.Containsf(t, window, "not implemented", "pprof mention at byte %d is not marked not implemented: %q", at, window)
		idx = at + 5
	}
	require.NotContains(t, text, "/debug/pprof")
}
