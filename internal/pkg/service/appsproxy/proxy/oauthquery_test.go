package proxy_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOAuthCallbackQueryNotInSpans(t *testing.T) {
	t.Parallel()
	env := startRefreshEnv(t)

	const code, state = "oauth-code-value-1f3a", "oauth-state-value-9c7d"
	env.get(oidcHost, "/_proxy/callback?code="+code+"&state="+state+"&foo=visible", nil, nil)

	spans := fmt.Sprintf("%+v", env.mocked.TestTelemetry().Spans(t))
	assert.NotContains(t, spans, code)
	assert.NotContains(t, spans, state)
	assert.Contains(t, spans, "visible", "other query values are still recorded")
}
