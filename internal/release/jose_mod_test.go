package release_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// patchedJoseContract returns why a go.mod body fails CVE-2026-116587's floor.
func patchedJoseContract(body string) []string {
	re := regexp.MustCompile(`(?m)^\s*(?:require\s+)?github\.com/go-jose/go-jose/v4\s+v(\d+)\.(\d+)\.(\d+)\b`)
	m := re.FindStringSubmatch(body)
	if m == nil {
		return []string{"github.com/go-jose/go-jose/v4 require"}
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	if joseCVE2026116587Patched(major, minor, patch) {
		return nil
	}
	return []string{"github.com/go-jose/go-jose/v4 >= v4.1.6"}
}

func joseCVE2026116587Patched(major, minor, patch int) bool {
	if major != 4 {
		return major > 4
	}
	if minor > 1 {
		return true
	}
	if minor == 1 {
		return patch >= 6
	}
	return false
}

func TestPatchedJoseContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		body    string
		missing []string
	}{
		{
			name:    "empty",
			body:    "",
			missing: []string{"github.com/go-jose/go-jose/v4 require"},
		},
		{
			name:    "comment only",
			body:    "// github.com/go-jose/go-jose/v4 v4.1.6\n",
			missing: []string{"github.com/go-jose/go-jose/v4 require"},
		},
		{
			name:    "vulnerable 4.1.4",
			body:    "\tgithub.com/go-jose/go-jose/v4 v4.1.4\n",
			missing: []string{"github.com/go-jose/go-jose/v4 >= v4.1.6"},
		},
		{
			name:    "vulnerable 4.1.5",
			body:    "require github.com/go-jose/go-jose/v4 v4.1.5\n",
			missing: []string{"github.com/go-jose/go-jose/v4 >= v4.1.6"},
		},
		{
			name: "happy 4.1.6",
			body: "\tgithub.com/go-jose/go-jose/v4 v4.1.6\n",
		},
		{
			name: "happy 4.2.0",
			body: "require github.com/go-jose/go-jose/v4 v4.2.0\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.missing, patchedJoseContract(tc.body))
		})
	}
}

func TestGoModPinsJosePastCVE2026116587(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	require.NoError(t, err)
	require.NotEmpty(t, body)
	require.Empty(t, patchedJoseContract(string(body)), "go.mod must pin go-jose/v4 past CVE-2026-116587")
}
