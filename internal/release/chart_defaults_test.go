package release_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

type networkPolicyValues struct {
	Enabled bool `yaml:"enabled"`
}

type storeChartValues struct {
	Env struct {
		AuthMode string `yaml:"authMode"`
	} `yaml:"env"`
	Secrets struct {
		ExistingSecret string `yaml:"existingSecret"`
	} `yaml:"secrets"`
	Metrics struct {
		PerTenant string `yaml:"perTenant"`
	} `yaml:"metrics"`
	NetworkPolicy networkPolicyValues `yaml:"networkPolicy"`
}

type alertChartValues struct {
	NetworkPolicy networkPolicyValues `yaml:"networkPolicy"`
}

func loadYAML(t *testing.T, rel string, dest any) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), rel))
	require.NoError(t, err)
	require.NoError(t, yaml.Unmarshal(body, dest))
}

func TestChartNetworkPolicyEnabledByDefault(t *testing.T) {
	t.Parallel()
	var store storeChartValues
	loadYAML(t, "deploy/charts/prism-store/values.yaml", &store)
	require.True(t, store.NetworkPolicy.Enabled, "prism-store networkPolicy.enabled default")

	var alert alertChartValues
	loadYAML(t, "deploy/charts/prism-alert/values.yaml", &alert)
	require.True(t, alert.NetworkPolicy.Enabled, "prism-alert networkPolicy.enabled default")
}

func TestChartMetricsPerTenantDefaultsOff(t *testing.T) {
	t.Parallel()
	var store storeChartValues
	loadYAML(t, "deploy/charts/prism-store/values.yaml", &store)
	require.Equal(t, "false", store.Metrics.PerTenant)
}

func TestChartAuthModeHelperDefaultsBearerWhenSecretSet(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "deploy/charts/prism-store/templates/_helpers.tpl"))
	require.NoError(t, err)
	text := string(body)
	require.Contains(t, text, `define "prism-store.authMode"`)
	require.Contains(t, text, "existingSecret")
	require.Contains(t, text, "bearer")

	sts, err := os.ReadFile(filepath.Join(repoRoot(t), "deploy/charts/prism-store/templates/statefulset.yaml"))
	require.NoError(t, err)
	require.Contains(t, string(sts), `include "prism-store.authMode"`)
	require.NotContains(t, string(sts), ".Values.env.authMode | quote")
}

func TestChartAuthModeHelperContract_edgeCases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		authMode, secret, want string
	}{
		{"none", "", "none"},
		{"none", "store-creds", "bearer"},
		{"", "store-creds", "bearer"},
		{"bearer", "store-creds", "bearer"},
		{"mtls", "store-creds", "mtls"},
		{"trusted-header", "store-creds", "trusted-header"},
		{"bearer", "", "bearer"},
	}
	for _, tc := range cases {
		t.Run(tc.authMode+"/"+tc.secret, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, chartAuthMode(tc.authMode, tc.secret))
		})
	}
}

func TestChartSecretlessAuthModeStaysNone(t *testing.T) {
	t.Parallel()
	var store storeChartValues
	loadYAML(t, "deploy/charts/prism-store/values.yaml", &store)
	require.Equal(t, "none", store.Env.AuthMode)
	require.Empty(t, store.Secrets.ExistingSecret)
}

func TestGoldenNetworkPolicyPresent(t *testing.T) {
	t.Parallel()
	for _, rel := range []string{
		"deploy/charts/prism-store/testdata/golden/default.yaml",
		"deploy/charts/prism-alert/testdata/golden/default.yaml",
	} {
		t.Run(rel, func(t *testing.T) {
			t.Parallel()
			body, err := os.ReadFile(filepath.Join(repoRoot(t), rel))
			require.NoError(t, err)
			require.Contains(t, string(body), "kind: NetworkPolicy")
		})
	}
}

func TestGoldenMetricsPerTenantFalse(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile(filepath.Join(repoRoot(t), "deploy/charts/prism-store/testdata/golden/default.yaml"))
	require.NoError(t, err)
	require.Contains(t, string(body), "name: METRICS_PER_TENANT")
	require.True(t, strings.Contains(string(body), "name: METRICS_PER_TENANT\n              value: \"false\""),
		"golden must ship METRICS_PER_TENANT=false")
}

// chartAuthMode is the helm helper contract: a wired Secret must not leave
// ingest on AUTH_MODE=none.
func chartAuthMode(authMode, existingSecret string) string {
	if authMode == "" {
		authMode = "none"
	}
	if existingSecret != "" && authMode == "none" {
		return "bearer"
	}
	return authMode
}
