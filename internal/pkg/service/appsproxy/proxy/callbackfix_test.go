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

func TestOAuthLogin_WebsocketHandshakeStartsLogin(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	resp := env.send(env.clientWithoutCookies(), oidcOrigin+"/ws", "Sec-Fetch-Mode", "websocket")
	assert.Equal(t, http.StatusFound, resp.StatusCode)
}
