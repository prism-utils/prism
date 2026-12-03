package release_test

import (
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

func loadYAML(t *testing.T, dest any, elem ...string) {
	t.Helper()
	require.NoError(t, yaml.Unmarshal(readRepo(t, elem...), dest))
}

func TestChartNetworkPolicyEnabledByDefault(t *testing.T) {
	t.Parallel()
	var store storeChartValues
	loadYAML(t, &store, "deploy", "charts", "prism-store", "values.yaml")
	require.True(t, store.NetworkPolicy.Enabled, "prism-store networkPolicy.enabled default")

	var alert alertChartValues
	loadYAML(t, &alert, "deploy", "charts", "prism-alert", "values.yaml")
	require.True(t, alert.NetworkPolicy.Enabled, "prism-alert networkPolicy.enabled default")
}

func TestChartMetricsPerTenantDefaultsOff(t *testing.T) {
	t.Parallel()
	var store storeChartValues
	loadYAML(t, &store, "deploy", "charts", "prism-store", "values.yaml")
	require.Equal(t, "false", store.Metrics.PerTenant)
}

func TestChartAuthModeHelperDefaultsBearerWhenSecretSet(t *testing.T) {
	t.Parallel()
	text := string(readRepo(t, "deploy", "charts", "prism-store", "templates", "_helpers.tpl"))
	require.Contains(t, text, `define "prism-store.authMode"`)
	require.Contains(t, text, "existingSecret")
	require.Contains(t, text, "bearer")

	sts := string(readRepo(t, "deploy", "charts", "prism-store", "templates", "statefulset.yaml"))
	require.Contains(t, sts, `include "prism-store.authMode"`)
	require.NotContains(t, sts, ".Values.env.authMode | quote")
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
	loadYAML(t, &store, "deploy", "charts", "prism-store", "values.yaml")
	require.Equal(t, "none", store.Env.AuthMode)
	require.Empty(t, store.Secrets.ExistingSecret)
}

func TestGoldenNetworkPolicyPresent(t *testing.T) {
	t.Parallel()
	for _, wf := range [][]string{
		{"deploy", "charts", "prism-store", "testdata", "golden", "default.yaml"},
		{"deploy", "charts", "prism-alert", "testdata", "golden", "default.yaml"},
	} {
		name := strings.Join(wf, "/")
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Contains(t, string(readRepo(t, wf...)), "kind: NetworkPolicy")
		})
	}
}

func TestGoldenMetricsPerTenantFalse(t *testing.T) {
	t.Parallel()
	body := string(readRepo(t, "deploy", "charts", "prism-store", "testdata", "golden", "default.yaml"))
	require.Contains(t, body, "name: METRICS_PER_TENANT")
	require.True(t, strings.Contains(body, "name: METRICS_PER_TENANT\n              value: \"false\""),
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
