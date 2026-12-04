package release_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// patchedXNetContract returns why a go.mod body fails CVE-2026-78669's floor.
func patchedXNetContract(body string) []string {
	re := regexp.MustCompile(`(?m)^\s*(?:require\s+)?golang\.org/x/net\s+v(\d+)\.(\d+)\.(\d+)\b`)
	m := re.FindStringSubmatch(body)
	if m == nil {
		return []string{"golang.org/x/net require"}
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	if xnetCVE202678669Patched(major, minor) {
		return nil
	}
	return []string{"golang.org/x/net >= v0.60.0"}
}

func xnetCVE202678669Patched(major, minor int) bool {
	if major != 0 {
		return major > 0
	}
	return minor >= 60
}

func TestPatchedXNetContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		body    string
		missing []string
	}{
		{
			name:    "empty",
			body:    "",
			missing: []string{"golang.org/x/net require"},
		},
		{
			name:    "comment only",
			body:    "// golang.org/x/net v0.60.0\n",
			missing: []string{"golang.org/x/net require"},
		},
		{
			name:    "vulnerable 0.58.0",
			body:    "\tgolang.org/x/net v0.58.0 // indirect\n",
			missing: []string{"golang.org/x/net >= v0.60.0"},
		},
		{
			name:    "vulnerable 0.59.0",
			body:    "require golang.org/x/net v0.59.0\n",
			missing: []string{"golang.org/x/net >= v0.60.0"},
		},
		{
			name: "happy 0.60.0",
			body: "\tgolang.org/x/net v0.60.0 // indirect\n",
		},
		{
			name: "happy 0.63.0",
			body: "require golang.org/x/net v0.63.0\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.missing, patchedXNetContract(tc.body))
		})
	}
}

func TestGoModPinsXNetPastCVE202678669(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	require.NoError(t, err)
	require.NotEmpty(t, body)
	require.Empty(t, patchedXNetContract(string(body)), "go.mod must pin golang.org/x/net past CVE-2026-78669")
}
