package release_test

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// patchedLibblkidContract lists contract clauses missing from a Dockerfile body.
// A next util-linux CVE bump should fail here until the pin is updated.
func patchedLibblkidContract(body string) []string {
	flat := strings.ReplaceAll(body, "\\\n", " ")
	var missing []string
	if !regexp.MustCompile(`apt-get install[^\n]*libblkid1`).MatchString(flat) {
		missing = append(missing, "apt-get install libblkid1")
	}
	if !strings.Contains(flat, "apt-get upgrade") {
		missing = append(missing, "apt-get upgrade")
	}
	if !strings.Contains(body, "trixie-security") {
		missing = append(missing, "trixie-security")
	}
	if !strings.Contains(body, "2.41.5-0+deb13u1") {
		missing = append(missing, "2.41.5-0+deb13u1")
	}
	return missing
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	require.True(t, ok, "runtime.Caller")
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func readRepo(t *testing.T, elem ...string) []byte {
	t.Helper()
	parts := append([]string{repoRoot(t)}, elem...)
	body, err := os.ReadFile(filepath.Join(parts...))
	require.NoError(t, err)
	return body
}

// runtimeFromImage returns the last uncommented FROM image (the runtime
// stage). Comments that name trixie-slim must not hide a bookworm base:
// v1.2.0 and v1.3.0 GHCR store tags are broken (CGO vs glibc 2.36).
func runtimeFromImage(body string) string {
	re := regexp.MustCompile(`(?m)^FROM(?:\s+--platform=\S+)?\s+(\S+)`)
	ms := re.FindAllStringSubmatch(body, -1)
	if len(ms) == 0 {
		return ""
	}
	return ms[len(ms)-1][1]
}

func goreleaserDockerfiles(body string) map[string]string {
	out := make(map[string]string)
	var id string
	inDockers := false
	idRe := regexp.MustCompile(`^  - id: (\S+)$`)
	dfRe := regexp.MustCompile(`^    dockerfile: (\S+)$`)
	for _, line := range strings.Split(body, "\n") {
		if line == "dockers:" {
			inDockers = true
			continue
		}
		if inDockers && (line == "docker_manifests:" || line == "docker_signs:") {
			break
		}
		if !inDockers {
			continue
		}
		if m := idRe.FindStringSubmatch(line); m != nil {
			id = m[1]
			continue
		}
		if id == "" {
			continue
		}
		if m := dfRe.FindStringSubmatch(line); m != nil {
			out[id] = m[1]
			id = ""
		}
	}
	return out
}

func TestPatchedLibblkidContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		body    string
		missing []string
	}{
		{
			name:    "empty",
			body:    "",
			missing: []string{"apt-get install libblkid1", "apt-get upgrade", "trixie-security", "2.41.5-0+deb13u1"},
		},
		{
			name:    "comment only",
			body:    "# libblkid1 2.41.5-0+deb13u1 from trixie-security\nFROM debian:trixie-slim\n",
			missing: []string{"apt-get install libblkid1", "apt-get upgrade"},
		},
		{
			name:    "install without security pin",
			body:    "RUN apt-get update \\\n && apt-get install -y --no-install-recommends libblkid1 \\\n && apt-get upgrade -y\n",
			missing: []string{"trixie-security", "2.41.5-0+deb13u1"},
		},
		{
			name: "happy continued RUN",
			body: "# libblkid1 2.41-5 is CVE-2026-53615 HIGH; trixie-security ships 2.41.5-0+deb13u1.\n" +
				"RUN apt-get update \\\n && apt-get install -y --no-install-recommends ca-certificates libstdc++6 libblkid1 \\\n && apt-get upgrade -y \\\n && rm -rf /var/lib/apt/lists/*\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.missing, patchedLibblkidContract(tc.body))
		})
	}
}

func TestReleaseDockerfilesUpgradeLibblkidFromTrixieSecurity(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	for _, name := range []string{"Dockerfile.release", "Dockerfile.store.release"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			body, err := os.ReadFile(filepath.Join(root, name))
			require.NoError(t, err)
			require.NotEmpty(t, body)
			require.Empty(t, patchedLibblkidContract(string(body)), "%s must install patched libblkid from trixie-security", name)
			require.Contains(t, string(body), "debian:trixie-slim")
		})
	}
}

func TestRuntimeFromImage_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
		want string
	}{
		{name: "empty"},
		{name: "comment only", body: "# FROM debian:trixie-slim\n"},
		{
			name: "v1.3.0 mismatch comment names trixie FROM bookworm",
			body: "# debian:trixie-slim. The store binary is CGO.\nFROM debian:bookworm-slim\n",
			want: "debian:bookworm-slim",
		},
		{
			name: "happy single stage",
			body: "# bookworm-slim (2.36) crashes at load\nFROM debian:trixie-slim\n",
			want: "debian:trixie-slim",
		},
		{
			name: "multi-stage bookworm builder trixie runtime",
			body: "FROM golang:1.26.11-bookworm AS build\nFROM debian:trixie-slim\n",
			want: "debian:trixie-slim",
		},
		{
			name: "from as runtime",
			body: "FROM debian:bookworm-slim AS runtime\n",
			want: "debian:bookworm-slim",
		},
		{
			name: "platform flag",
			body: "FROM --platform=linux/amd64 debian:trixie-slim\n",
			want: "debian:trixie-slim",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, runtimeFromImage(tc.body))
		})
	}
}

func TestStoreReleaseRuntimeFromIsTrixieSlim(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Dockerfile.store.release", "Dockerfile.release"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := runtimeFromImage(string(readRepo(t, name)))
			require.Equal(t, "debian:trixie-slim", got, "release store must be trixie-slim")
			require.NotContains(t, got, "bookworm")
		})
	}
}

func TestE2ERuntimeDockerfilesUseTrixieSlim(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Dockerfile.agent.cgo", "Dockerfile.store.build"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := runtimeFromImage(string(readRepo(t, name)))
			require.Equal(t, "debian:trixie-slim", got)
			require.NotContains(t, got, "bookworm")
		})
	}
}

func TestGoreleaserDockerfiles_edgeCases(t *testing.T) {
	t.Parallel()
	body := "dockers:\n  - id: store-amd64\n    dockerfile: Dockerfile.store.release\n  - id: prism-amd64\n    dockerfile: Dockerfile.release\ndocker_manifests:\n"
	got := goreleaserDockerfiles(body)
	require.Equal(t, map[string]string{
		"store-amd64": "Dockerfile.store.release",
		"prism-amd64": "Dockerfile.release",
	}, got)
	require.Empty(t, goreleaserDockerfiles(""))
	require.Empty(t, goreleaserDockerfiles("builds:\n  - id: prism-store\n"))
}

func TestGoreleaserStoreDockersUseStoreReleaseDockerfile(t *testing.T) {
	t.Parallel()
	got := goreleaserDockerfiles(string(readRepo(t, ".goreleaser.yaml")))
	require.Equal(t, "Dockerfile.store.release", got["store-amd64"])
	require.Equal(t, "Dockerfile.store.release", got["store-arm64"])
}

func TestAlertReleaseDockerfileStaysDistroless(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "Dockerfile.alert.release"))
	require.NoError(t, err)
	text := string(body)
	require.Contains(t, text, "distroless")
	require.NotContains(t, text, "apt-get")
	require.NotContains(t, text, "libblkid1")
}
