package release_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// patchedCompressContract returns why a go.mod body fails CVE-2026-63209's floor.
func patchedCompressContract(body string) []string {
	re := regexp.MustCompile(`(?m)^\s*(?:require\s+)?github\.com/klauspost/compress\s+v(\d+)\.(\d+)\.(\d+)\b`)
	m := re.FindStringSubmatch(body)
	if m == nil {
		return []string{"github.com/klauspost/compress require"}
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	if compressCVE202663209Patched(major, minor, patch) {
		return nil
	}
	return []string{"github.com/klauspost/compress >= v1.18.7"}
}

func compressCVE202663209Patched(major, minor, patch int) bool {
	if major != 1 {
		return major > 1
	}
	if minor > 18 {
		return true
	}
	if minor == 18 {
		return patch >= 7
	}
	return false
}

func TestPatchedCompressContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		body    string
		missing []string
	}{
		{
			name:    "empty",
			body:    "",
			missing: []string{"github.com/klauspost/compress require"},
		},
		{
			name:    "comment only",
			body:    "// github.com/klauspost/compress v1.18.7\n",
			missing: []string{"github.com/klauspost/compress require"},
		},
		{
			name:    "vulnerable 1.18.6",
			body:    "\tgithub.com/klauspost/compress v1.18.6 // indirect\n",
			missing: []string{"github.com/klauspost/compress >= v1.18.7"},
		},
		{
			name: "happy 1.18.7",
			body: "\tgithub.com/klauspost/compress v1.18.7 // indirect\n",
		},
		{
			name: "happy 1.20.5",
			body: "require github.com/klauspost/compress v1.20.5\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.missing, patchedCompressContract(tc.body))
		})
	}
}

func TestGoModPinsCompressPastCVE202663209(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	require.NoError(t, err)
	require.NotEmpty(t, body)
	require.Empty(t, patchedCompressContract(string(body)), "go.mod must pin klauspost/compress past CVE-2026-63209")
}
