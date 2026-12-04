package release_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// patchedGo12611Contract returns why a version triple fails the 1.26.11 stdlib floor
// (CVE-2026-97031 is 1.26.9; 1.26.11 is the current 1.26 patch).
func patchedGo12611Contract(major, minor, patch int) bool {
	if major != 1 {
		return major > 1
	}
	if minor > 26 {
		return true
	}
	if minor == 26 {
		return patch >= 11
	}
	return false
}

func parseGoSemver(s string) (major, minor, patch int, ok bool) {
	m := regexp.MustCompile(`^(\d+)\.(\d+)(?:\.(\d+))?$`).FindStringSubmatch(s)
	if m == nil {
		return 0, 0, 0, false
	}
	major, _ = strconv.Atoi(m[1])
	minor, _ = strconv.Atoi(m[2])
	if m[3] != "" {
		patch, _ = strconv.Atoi(m[3])
	}
	return major, minor, patch, true
}

func goBuilderFromLine(body string) string {
	re := regexp.MustCompile(`(?m)^FROM golang:(\S+)`)
	m := re.FindStringSubmatch(body)
	if m == nil {
		return ""
	}
	return m[1]
}

func goBuilderPatched(tag string) bool {
	base := strings.TrimSuffix(tag, "-bookworm")
	major, minor, patch, ok := parseGoSemver(base)
	if !ok {
		return false
	}
	return patchedGo12611Contract(major, minor, patch)
}

func TestPatchedGo12611Contract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		tag  string
		ok   bool
	}{
		{name: "empty", tag: ""},
		{name: "floating 1.25", tag: "1.25"},
		{name: "vulnerable 1.25.13", tag: "1.25.13"},
		{name: "floating 1.26", tag: "1.26"},
		{name: "ech floor 1.26.9 still short of current patch", tag: "1.26.9"},
		{name: "1.26.10 still short of current patch", tag: "1.26.10"},
		{name: "happy 1.26.11", tag: "1.26.11", ok: true},
		{name: "happy 1.26.11-bookworm", tag: "1.26.11-bookworm", ok: true},
		{name: "happy 1.27.0", tag: "1.27.0", ok: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.ok, goBuilderPatched(tc.tag))
		})
	}
}

func TestCompileDockerfilesPinGo12611(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	want := map[string]string{
		"Dockerfile":             "1.26.11",
		"Dockerfile.agent.cgo":   "1.26.11-bookworm",
		"Dockerfile.store.build": "1.26.11-bookworm",
	}
	for name, tag := range want {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			body, err := os.ReadFile(filepath.Join(root, name))
			require.NoError(t, err)
			got := goBuilderFromLine(string(body))
			require.Equal(t, tag, got, "%s FROM golang: tag", name)
			require.True(t, goBuilderPatched(got), "%s must compile with Go >= 1.26.11 (CVE-2026-97031)", name)
		})
	}
}

func TestGoModToolchainPinsGo12611(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	require.NoError(t, err)
	re := regexp.MustCompile(`(?m)^toolchain go(\d+\.\d+\.\d+)\s*$`)
	m := re.FindStringSubmatch(string(body))
	require.NotNil(t, m, "go.mod must declare a patch toolchain")
	require.True(t, goBuilderPatched(m[1]), "go.mod toolchain must be Go >= 1.26.11 (CVE-2026-97031), got go%s", m[1])
}

func TestCIAndReleasePinGo12611(t *testing.T) {
	t.Parallel()
	re := regexp.MustCompile(`go-version:\s*"([^"]+)"`)
	for _, name := range []string{
		filepath.Join(".github", "workflows", "ci.yml"),
		filepath.Join(".github", "workflows", "release.yml"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			body := string(readRepo(t, strings.Split(name, string(filepath.Separator))...))
			matches := re.FindAllStringSubmatch(body, -1)
			require.NotEmpty(t, matches, "%s has no go-version pins", name)
			for _, m := range matches {
				require.Truef(t, goBuilderPatched(m[1]), "%s go-version %q must be Go >= 1.26.11 (CVE-2026-97031)", name, m[1])
			}
		})
	}
}
