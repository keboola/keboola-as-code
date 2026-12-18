package proxy_test

import (
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOAuthLogin_SubresourceRequestKeepsLoginState(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)
	client := env.clientWithoutCookies()
	env.providers[0].QueueUser(freshnessUser())

	resp := env.send(client, oidcOrigin+"/", "Sec-Fetch-Mode", "navigate", "Sec-Fetch-Dest", "document")
	require.Equal(t, http.StatusFound, resp.StatusCode)
	authorize := resp.Header.Get("Location")

	poll := env.send(client, oidcOrigin+"/_stcore/health", "Sec-Fetch-Mode", "cors", "Sec-Fetch-Dest", "empty", "Accept", "*/*")
	assert.Equal(t, http.StatusUnauthorized, poll.StatusCode)
	assert.Empty(t, poll.Header.Get("Location"))
	assert.Empty(t, poll.Cookies(), "a subresource request must not touch the login cookies")

	resp = env.send(client, authorize)
	require.Equal(t, http.StatusFound, resp.StatusCode)
	resp = env.send(client, resp.Header.Get("Location"))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp = env.send(client, extractMetaRefreshTag(t, body))
	assert.Equal(t, http.StatusFound, resp.StatusCode)
}

func TestOAuthCallback_WithoutStateIsBadRequest(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	for _, path := range []string{
		"/_proxy/callback?continue_auth=true",
		"/_proxy/callback?code=abc&continue_auth=true",
	} {
		resp := env.get(oidcHost, path, nil, nil)
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, path)
		assert.Contains(t, readBody(t, resp), `href="/">Open the app</a>`, path)
	}
}

func TestOAuthCallback_ProviderErrorWithoutStateReachesProxy(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	resp := env.get(oidcHost, "/_proxy/callback?error=access_denied&continue_auth=true", nil, nil)
	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
}

func TestOAuthLogin_WebsocketHandshakeKeepsLoginState(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	resp := env.send(env.clientWithoutCookies(), oidcOrigin+"/ws", "Sec-Fetch-Mode", "websocket")
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	for _, c := range resp.Cookies() {
		assert.NotContains(t, c.Name, "csrf", "a websocket handshake must not overwrite the login CSRF cookie")
	}
}
