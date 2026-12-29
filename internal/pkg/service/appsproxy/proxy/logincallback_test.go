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

func TestOAuthLogin_ParallelTabsBothSucceed(t *testing.T) {
	t.Parallel()

	finishCallback := func(t *testing.T, env *previewEnv, client *http.Client, authorizeURL string) *http.Response {
		t.Helper()
		resp := env.send(client, authorizeURL)
		require.Equal(t, http.StatusFound, resp.StatusCode)
		resp = env.send(client, resp.Header.Get("Location"))
		require.Equal(t, http.StatusOK, resp.StatusCode)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return env.send(client, extractMetaRefreshTag(t, body))
	}

	t.Run("second tab finishes first", func(t *testing.T) {
		t.Parallel()
		env := startRefreshEnv(t)
		client := env.clientWithoutCookies()
		env.providers[0].QueueUser(freshnessUser())
		env.providers[0].QueueUser(freshnessUser())

		respA := env.send(client, oidcOrigin+"/", "Sec-Fetch-Mode", "navigate", "Sec-Fetch-Dest", "document")
		require.Equal(t, http.StatusFound, respA.StatusCode)
		respB := env.send(client, oidcOrigin+"/", "Sec-Fetch-Mode", "navigate", "Sec-Fetch-Dest", "document")
		require.Equal(t, http.StatusFound, respB.StatusCode)

		cbB := finishCallback(t, env, client, respB.Header.Get("Location"))
		require.Equal(t, http.StatusFound, cbB.StatusCode)
		cbA := finishCallback(t, env, client, respA.Header.Get("Location"))
		assert.Equal(t, http.StatusFound, cbA.StatusCode)
	})

	t.Run("first tab finishes first", func(t *testing.T) {
		t.Parallel()
		env := startRefreshEnv(t)
		client := env.clientWithoutCookies()
		env.providers[0].QueueUser(freshnessUser())
		env.providers[0].QueueUser(freshnessUser())

		respA := env.send(client, oidcOrigin+"/", "Sec-Fetch-Mode", "navigate", "Sec-Fetch-Dest", "document")
		require.Equal(t, http.StatusFound, respA.StatusCode)
		respB := env.send(client, oidcOrigin+"/", "Sec-Fetch-Mode", "navigate", "Sec-Fetch-Dest", "document")
		require.Equal(t, http.StatusFound, respB.StatusCode)

		cbA := finishCallback(t, env, client, respA.Header.Get("Location"))
		require.Equal(t, http.StatusFound, cbA.StatusCode)
		cbB := finishCallback(t, env, client, respB.Header.Get("Location"))
		assert.Equal(t, http.StatusFound, cbB.StatusCode)
	})
}

func TestOAuthCallback_MissingCSRFShowsSignInError(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)
	client := env.clientWithoutCookies()
	env.providers[0].QueueUser(freshnessUser())

	resp := env.send(client, oidcOrigin+"/", "Sec-Fetch-Mode", "navigate", "Sec-Fetch-Dest", "document")
	require.Equal(t, http.StatusFound, resp.StatusCode)
	resp = env.send(client, resp.Header.Get("Location"))
	require.Equal(t, http.StatusFound, resp.StatusCode)
	callbackURL := resp.Header.Get("Location")

	// Drop all cookies to simulate a missing CSRF cookie on callback.
	clientWithoutCSRF := env.clientWithoutCookies()
	resp = env.send(clientWithoutCSRF, callbackURL)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	resp = env.send(clientWithoutCSRF, extractMetaRefreshTag(t, body))
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	errBody := readBody(t, resp)
	assert.Contains(t, errBody, "The sign-in did not complete")
	assert.Contains(t, errBody, "Open the app to sign in again.")
	assert.Contains(t, errBody, `href="/">Open the app</a>`)
	assert.NotContains(t, errBody, `href="">Try again</a>`)
	assert.NotContains(t, errBody, "You don&#39;t have access to this app")
}

func TestOAuthCallback_ProviderErrorCSRFIsNotSignInError(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	resp := env.get(oidcHost, "/_proxy/callback?error=CSRF&continue_auth=true", nil, nil)
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	errBody := readBody(t, resp)
	assert.Contains(t, errBody, "You don&#39;t have access to this app")
	assert.NotContains(t, errBody, "The sign-in did not complete")
}
