package proxy_test

import (
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serverSpans returns the printed spans once they contain marker, which is set when a server span ends.
func (e *previewEnv) serverSpans(marker string) string {
	e.t.Helper()
	var spans string
	require.Eventually(e.t, func() bool {
		spans = fmt.Sprintf("%+v", e.mocked.TestTelemetry().Spans(e.t))
		return strings.Contains(spans, marker)
	}, 5*time.Second, 10*time.Millisecond)
	return spans
}

func TestOAuthCallbackQueryNotInSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	const code, state = "oauth-code-value-1f3a", "oauth-state-value-9c7d"
	env.get(oidcHost, "/_proxy/callback?code="+code+"&state="+state+"&foo=visible", nil, nil)

	spans := env.serverSpans("Name:http.server.request")
	assert.NotContains(t, spans, code)
	assert.NotContains(t, spans, state)
	assert.Contains(t, spans, "foo=visible")
}

func TestOAuthRedirectStateNotInSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	resp := env.get(oidcHost, "/", nil, nil)
	require.Equal(t, http.StatusFound, resp.StatusCode)
	location, err := url.Parse(resp.Header.Get("Location"))
	require.NoError(t, err)
	require.NotEmpty(t, location.Query().Get("state"))
	state := regexp.MustCompile(`[?&]state=([^&]+)`).FindStringSubmatch(resp.Header.Get("Location"))[1]

	spans := env.serverSpans("Name:http.server.request")
	assert.NotContains(t, spans, state)
	assert.Contains(t, spans, "client_id="+location.Query().Get("client_id"), "other Location query values are still recorded")
}

func TestOAuthCallbackRefererNotInSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	const code, state = "oauth-code-value-1f3a", "oauth-state-value-9c7d"
	callback := "/_proxy/callback?code=" + code + "&state=" + state + "&foo=visible"
	page := env.get(oidcHost, callback, nil, nil)
	assert.Equal(t, "no-referrer", page.Header.Get("Referrer-Policy"), "the error page must not send its URL as Referer")

	// A browser sends the page URL as Referer when the error page loads its same-origin assets.
	env.get(oidcHost, "/_proxy/assets/styles.css", nil, map[string]string{"Referer": "https://" + oidcHost + callback})

	spans := env.serverSpans("http.header.referer")
	assert.NotContains(t, spans, code)
	assert.NotContains(t, spans, state)
	assert.Contains(t, spans, "foo=visible", "other Referer query values are still recorded")
}

func TestOAuthCallbackQueryNotInAccessLog(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	const code, state = "oauth-code-value-1f3a", "oauth-state-value-9c7d"
	env.get(oidcHost, "/_proxy/callback?code="+code+"&state="+state+"&foo=visible", nil, nil)

	var logs string
	require.Eventually(t, func() bool {
		logs = env.mocked.DebugLogger().AllMessages()
		return strings.Contains(logs, "/_proxy/callback")
	}, 5*time.Second, 10*time.Millisecond)
	assert.NotContains(t, logs, code)
	assert.NotContains(t, logs, state)
	assert.Contains(t, logs, "foo=visible", "other query values are still logged")
}

var secretQueryValues = map[string]string{
	"token":         "secret-token-value-1",
	"access_token":  "secret-access-token-value-2",
	"api_key":       "secret-api-key-value-3",
	"password":      "secret-password-value-4",
	"client_secret": "secret-client-secret-value-5",
}

func secretQuery() string {
	var q strings.Builder
	for _, key := range []string{"token", "access_token", "api_key", "password", "client_secret"} {
		q.WriteString(key + "=" + secretQueryValues[key] + "&")
	}
	q.WriteString("foo=visible")
	return q.String()
}

func TestSecretQueryNotInServerSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	env.get(oidcHost, "/_proxy/assets/styles.css?"+secretQuery(), nil, nil)

	spans := env.serverSpans("Name:http.server.request")
	for key, value := range secretQueryValues {
		assert.NotContains(t, spans, value, key)
	}
	assert.Contains(t, spans, "foo=visible", "other query values are still recorded")
}

func TestSecretQueryNotInRefererSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	page := "https://" + oidcHost + "/page?" + secretQuery()
	env.get(oidcHost, "/_proxy/assets/styles.css", nil, map[string]string{"Referer": page})

	spans := env.serverSpans("http.header.referer")
	for key, value := range secretQueryValues {
		assert.NotContains(t, spans, value, key)
	}
	assert.Contains(t, spans, "foo=visible", "other Referer query values are still recorded")
}

func TestSecretQueryNotInAccessLog(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	env.get(oidcHost, "/_proxy/callback?"+secretQuery(), nil, nil)

	var logs string
	require.Eventually(t, func() bool {
		logs = env.mocked.DebugLogger().AllMessages()
		return strings.Contains(logs, "/_proxy/callback")
	}, 5*time.Second, 10*time.Millisecond)
	for key, value := range secretQueryValues {
		assert.NotContains(t, logs, value, key)
	}
	assert.Contains(t, logs, "foo=visible", "other query values are still logged")
}
