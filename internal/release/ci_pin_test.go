package release_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	checkoutV4SHA = "34e114876b0b11c390a56381ad16ebd13914f8d5"
	setupGoV5SHA  = "40f1582b2485089dde7abd97c1529aa768e1baff"
	golangciLint  = "v2.15.0"
)

var (
	usesLine = regexp.MustCompile(`(?m)^\s+- uses:\s+(\S+)`)
	shaRef   = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*@[0-9a-f]{40}$`)
)

func workflowUses(t *testing.T, rel string) []string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), rel))
	require.NoError(t, err)
	var out []string
	for _, m := range usesLine.FindAllStringSubmatch(string(body), -1) {
		out = append(out, m[1])
	}
	require.NotEmpty(t, out, "%s has no uses: lines", rel)
	return out
}

func TestCIGolangCILintPin(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), ".github/workflows/ci.yml"))
	require.NoError(t, err)
	require.Contains(t, string(body), "golangci-lint@"+golangciLint)
	require.NotContains(t, string(body), "golangci-lint@v2.12.0")
}

func TestWorkflowActionsAreSHAPinned(t *testing.T) {
	t.Parallel()
	for _, rel := range []string{".github/workflows/ci.yml", ".github/workflows/release.yml"} {
		t.Run(rel, func(t *testing.T) {
			t.Parallel()
			for _, use := range workflowUses(t, rel) {
				require.Truef(t, shaRef.MatchString(use), "%s uses %q — pin to a 40-char commit SHA, not a floating tag", rel, use)
			}
		})
	}
}

func TestWorkflowPinsCheckoutAndSetupGo(t *testing.T) {
	t.Parallel()
	var all []string
	for _, rel := range []string{".github/workflows/ci.yml", ".github/workflows/release.yml"} {
		all = append(all, workflowUses(t, rel)...)
	}
	joined := strings.Join(all, "\n")
	require.Contains(t, joined, "actions/checkout@"+checkoutV4SHA)
	require.Contains(t, joined, "actions/setup-go@"+setupGoV5SHA)
	require.NotContains(t, joined, "actions/checkout@v4")
	require.NotContains(t, joined, "actions/setup-go@v5")
}

func TestPatchedActionSHAContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want bool
	}{
		{"actions/checkout@v4", false},
		{"actions/setup-go@v5", false},
		{"actions/checkout@" + checkoutV4SHA, true},
		{"actions/setup-go@" + setupGoV5SHA, true},
		{"anchore/sbom-action/download-syft@dfcb83b97731532d72be422cbc51ee64adb6fd56", true},
		{"azure/setup-helm@v4", false},
		{"aquasecurity/trivy-action@v0.36.0", false},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, shaRef.MatchString(tc.in))
		})
	}
}
