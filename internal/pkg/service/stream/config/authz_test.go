package config_test

import (
	"net/netip"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
)

func TestAPI_Validate_AuthzCheck(t *testing.T) {
	t.Parallel()

	enabled := func() config.API {
		api := config.New().API
		api.PublicURL = &url.URL{Scheme: "https", Host: "stream.example.com"}
		api.KubernetesTokenPath = "/var/run/secrets/identity"
		api.AuthzCheck.Enabled = true
		api.AuthzCheck.TrustedProxies = []string{"10.0.0.0/8"}
		return api
	}

	valid := enabled()
	require.NoError(t, valid.Validate())

	for name, change := range map[string]func(*config.API){
		"kubernetes token path": func(a *config.API) { a.KubernetesTokenPath = "" },
		"trusted proxies":       func(a *config.API) { a.AuthzCheck.TrustedProxies = nil },
		"trusted proxy network": func(a *config.API) { a.AuthzCheck.TrustedProxies = []string{"10.0.0.1"} },
		"timeouts":              func(a *config.API) { a.AuthzCheck.Timeout = 0 },
		"timeouts and":          func(a *config.API) { a.AuthzCheck.ShadowTimeout = 0 },
		"concurrency":           func(a *config.API) { a.AuthzCheck.ShadowConcurrency = 0 },
	} {
		api := enabled()
		change(&api)
		require.ErrorContains(t, api.Validate(), name)

		api.AuthzCheck.Enabled = false
		require.NoError(t, api.Validate(), "nothing is required with the check switched off")
	}
}

func TestAuthzCheck_ProxyNetworks(t *testing.T) {
	t.Parallel()

	networks, err := config.AuthzCheck{TrustedProxies: []string{"10.0.0.0/8", "2001:db8::/32"}}.ProxyNetworks()
	require.NoError(t, err)
	assert.Equal(t, []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("2001:db8::/32")}, networks)

	_, err = config.AuthzCheck{TrustedProxies: []string{"10.0.0.0/8", "10.0.0.1"}}.ProxyNetworks()
	require.ErrorContains(t, err, "invalid trusted proxy network")
}
