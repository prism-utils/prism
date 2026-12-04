package release_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// storeSmokeContract lists why a release.yml store-smoke step cannot prove the
// image boots. Unset AUTH_MODE fails process start (wave1 S22); docker run
// --rm -d deletes the container on that exit so logs are empty.
func storeSmokeContract(step string) []string {
	var missing []string
	if !strings.Contains(step, "-e AUTH_MODE=none") {
		missing = append(missing, "-e AUTH_MODE=none")
	}
	if regexp.MustCompile(`docker run[^\n]*--rm[^\n]*-d`).MatchString(step) ||
		regexp.MustCompile(`docker run[^\n]*-d[^\n]*--rm`).MatchString(step) {
		missing = append(missing, "detached run must not use --rm")
	}
	if !strings.Contains(step, "prism-store listening") {
		missing = append(missing, "prism-store listening")
	}
	return missing
}

func yamlNamedStep(body, name string) string {
	marker := "- name: " + name
	i := strings.Index(body, marker)
	if i < 0 {
		return ""
	}
	rest := body[i:]
	next := strings.Index(rest[len(marker):], "\n      - name:")
	if next < 0 {
		return rest
	}
	return rest[:len(marker)+next]
}

func TestStoreSmokeContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		step    string
		missing []string
	}{
		{
			name:    "empty",
			missing: []string{"-e AUTH_MODE=none", "prism-store listening"},
		},
		{
			name: "rm-d without auth",
			step: "docker run --rm -d --name prism-store-smoke prism-store:scan\n" +
				`grep -q "prism-store listening"`,
			missing: []string{"-e AUTH_MODE=none", "detached run must not use --rm"},
		},
		{
			name: "d-then-rm without auth",
			step: "docker run -d --rm --name prism-store-smoke prism-store:scan\n" +
				`grep -q "prism-store listening"`,
			missing: []string{"-e AUTH_MODE=none", "detached run must not use --rm"},
		},
		{
			name:    "auth but no listening grep",
			step:    "docker run -d --name prism-store-smoke -e AUTH_MODE=none prism-store:scan\n",
			missing: []string{"prism-store listening"},
		},
		{
			name: "happy",
			step: "docker run -d --name prism-store-smoke -e AUTH_MODE=none prism-store:scan\n" +
				`if docker logs prism-store-smoke 2>&1 | grep -q "prism-store listening"; then`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.missing, storeSmokeContract(tc.step))
		})
	}
}

func TestReleaseStoreSmokeSetsExplicitNoneAuth(t *testing.T) {
	t.Parallel()
	body := string(readRepo(t, ".github", "workflows", "release.yml"))
	step := yamlNamedStep(body, "store image runtime smoke (glibc/base skew gate)")
	require.NotEmpty(t, step, "store smoke step must exist")
	require.Empty(t, storeSmokeContract(step), "store smoke must pass AUTH_MODE=none and keep the container for logs")
}

func TestStoreReleaseDockerfileDoesNotBakeOpenAuth(t *testing.T) {
	t.Parallel()
	body := string(readRepo(t, "Dockerfile.store.release"))
	require.NotRegexp(t, `(?m)^\s*ENV\s+AUTH_MODE=`, body, "production image must not default AUTH_MODE=none")
}
