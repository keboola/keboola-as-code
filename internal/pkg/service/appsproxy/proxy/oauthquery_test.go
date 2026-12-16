package proxy_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serverSpans returns the printed spans once the "http.server.request" span has ended.
func (e *previewEnv) serverSpans() string {
	e.t.Helper()
	var spans string
	require.Eventually(e.t, func() bool {
		spans = fmt.Sprintf("%+v", e.mocked.TestTelemetry().Spans(e.t))
		return strings.Contains(spans, "Name:http.server.request")
	}, 5*time.Second, 10*time.Millisecond)
	return spans
}

func TestOAuthCallbackQueryNotInSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	const code, state = "oauth-code-value-1f3a", "oauth-state-value-9c7d"
	env.get(oidcHost, "/_proxy/callback?code="+code+"&state="+state+"&foo=visible", nil, nil)

	spans := env.serverSpans()
	assert.NotContains(t, spans, code)
	assert.NotContains(t, spans, state)
	assert.Contains(t, spans, "visible", "other query values are still recorded")
}
