package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/filesystem"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

// fakeResolverTransport answers every request like Connection's auth-bridge
// resolver would: with the given status and JSON body. The SDK's exchanger uses
// http.DefaultClient, so installing this transport on it routes the resolver
// calls here without any network or host/port constraints.
type fakeResolverTransport struct {
	status int
	body   string
}

func (t *fakeResolverTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: t.status,
		Status:     http.StatusText(t.status),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(t.body)),
		Request:    req,
	}, nil
}

// The SDK exchanger's client has no transport of its own, so resolver calls fall
// back to http.DefaultTransport. Swapping it is global state, so tests that
// install a fake resolver must serialize on fakeResolverMu.
var (
	fakeResolverMu           sync.Mutex
	pristineDefaultTransport = http.DefaultTransport
)

// installFakeResolver routes the SDK exchanger's resolver calls to a fake
// Connection answering with the given status and body.
func installFakeResolver(t *testing.T, status int, body string) {
	t.Helper()
	http.DefaultTransport = &fakeResolverTransport{status: status, body: body}
	t.Cleanup(func() { http.DefaultTransport = pristineDefaultTransport })
}

// newTestAPIServer boots the real stream API server (middleware chain + Goa
// handlers + the production "stream.api." error writer) on an httptest server.
func newTestAPIServer(t *testing.T) *httptest.Server {
	t.Helper()
	ctx := t.Context()

	saTokenPath := filesystem.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(saTokenPath, []byte("sa-jwt"), 0o600))

	apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, ctx, func(cfg *config.Config) {
		cfg.API.KubernetesTokenPath = saTokenPath
		// These tests exercise the auth-bridge exchange path: with the bearer
		// project-scope builder enabled (the default since #2735), a bearer-safe
		// read endpoint like ListSources would take the bearer path instead.
		cfg.API.BearerProjectScope = false
	})

	server := NewServer(ctx, apiScp, mock.TestConfig())
	ts := httptest.NewServer(server.Handler)
	t.Cleanup(ts.Close)
	return ts
}

// A programmatic token rejected by Connection's auth-bridge must reach the
// caller through the whole stream stack: Goa security -> APIKeyAuth ->
// reqproject.go exchange -> the production error writer. The response carries
// the resolver's status, code and message.
func TestStreamEndpoint_BridgeRefusalReachesCaller(t *testing.T) {
	t.Parallel()
	fakeResolverMu.Lock()
	t.Cleanup(fakeResolverMu.Unlock) // runs after the transport is restored (cleanups are LIFO)

	installFakeResolver(t, http.StatusForbidden,
		`{"error":"The identity acts through custom roles and has no Storage token to resolve for this service.","code":"manage.authBridge.roleTokenScopeRequired","status":"error"}`,
	)
	ts := newTestAPIServer(t)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1/branches/default/sources", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer kbc_pat_secret")
	req.Header.Set(middleware.ProjectIDHeader, "123")

	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	assert.Contains(t, string(body), `"statusCode": 403`)
	assert.Contains(t, string(body), "manage.authBridge.roleTokenScopeRequired")
	assert.Contains(t, string(body), "acts through custom roles")
	assert.NotContains(t, string(body), "kbc_pat_secret")
}

// A programmatic token that the resolver resolves to a custom-role (non-master)
// token is rejected by the project scope with masterTokenRequired, and the
// production error writer prefixes the error name with "stream.api.".
func TestStreamEndpoint_CustomRoleTokenKeepsMasterTokenRequired(t *testing.T) {
	t.Parallel()
	fakeResolverMu.Lock()
	t.Cleanup(fakeResolverMu.Unlock) // runs after the transport is restored (cleanups are LIFO)

	installFakeResolver(t, http.StatusOK,
		`{"storageToken":"legacy-token","projectId":123,"tokenDetail":{"id":"token-id","isMasterToken":false,"isCustomRoleToken":true,"owner":{"id":123,"name":"Project 123"}}}`,
	)
	ts := newTestAPIServer(t)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1/branches/default/sources", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer kbc_pat_secret")
	req.Header.Set(middleware.ProjectIDHeader, "123")

	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	assert.Contains(t, string(body), `"error": "stream.api.masterTokenRequired"`)
	assert.Contains(t, string(body), "master token")
	assert.NotContains(t, string(body), "kbc_pat_secret")
	assert.NotContains(t, string(body), "legacy-token")
}
