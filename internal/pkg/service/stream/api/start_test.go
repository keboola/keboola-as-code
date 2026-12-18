package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/filesystem"
	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

// authBridgeResolvePath is Connection's auth-bridge resolver endpoint path, called by
// the SDK's StorageTokenExchanger (POST <connection URL>/manage/internal/auth-bridge/resolve-storage-token).
const authBridgeResolvePath = "/manage/internal/auth-bridge/resolve-storage-token"

// newTestAPIServer boots the real stream API server (middleware chain + Goa
// handlers + the production "stream.api." error writer) on an httptest server,
// with the default production config (BearerProjectScope on). The auth-bridge
// resolver calls of the token exchange are routed through a dedicated mock
// transport passed down the dependencies via commonDeps.WithExchangerHTTPClient
// (the SDK's keboola.WithExchangerHTTPClient), so no process-wide http.DefaultTransport
// swap is needed. The resolver answers every call with the given status and JSON body.
func newTestAPIServer(t *testing.T, resolverStatus int, resolverBody string) *httptest.Server {
	t.Helper()
	ctx := t.Context()

	saTokenPath := filesystem.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(saTokenPath, []byte("sa-jwt"), 0o600))

	// The mocked stream dependencies use connection.keboola.local as the Storage
	// API host, so the exchanger resolves against https://connection.keboola.local.
	resolverURL := "https://connection.keboola.local" + authBridgeResolvePath
	resolverTransport := httpmock.NewMockTransport()
	resolverTransport.RegisterResponder(http.MethodPost, resolverURL, func(_ *http.Request) (*http.Response, error) {
		resp := httpmock.NewStringResponse(resolverStatus, resolverBody)
		resp.Header.Set("Content-Type", "application/json")
		return resp, nil
	})

	apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, ctx, func(cfg *config.Config) {
		cfg.API.KubernetesTokenPath = saTokenPath
	}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: resolverTransport}))

	server := NewServer(ctx, apiScp, mock.TestConfig())
	ts := httptest.NewServer(server.Handler)
	t.Cleanup(ts.Close)
	return ts
}

// deleteSourceURL is a sink/source endpoint that passes ForceAuthBridgeExchange()
// (see service.APIKeyAuth -> requiresStorageTokenExchange), so with the default
// config (BearerProjectScope on) a programmatic token takes the auth-bridge
// exchange there, exactly as in production. The exchange runs during authentication,
// before the handler, so the resolver answer is all the caller sees.
func deleteSourceURL(ts *httptest.Server) string {
	return ts.URL + "/v1/branches/default/sources/123"
}

// A programmatic token rejected by Connection's auth-bridge must reach the
// caller through the whole stream stack: Goa security -> APIKeyAuth ->
// reqproject.go exchange -> the production error writer. The response carries
// the resolver's status, code and message.
func TestStreamEndpoint_BridgeRefusalReachesCaller(t *testing.T) {
	t.Parallel()
	ts := newTestAPIServer(t, http.StatusForbidden,
		`{"error":"The identity acts through custom roles and has no Storage token to resolve for this service.","code":"manage.authBridge.roleTokenScopeRequired","status":"error"}`,
	)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, deleteSourceURL(ts), nil)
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
	ts := newTestAPIServer(t, http.StatusOK,
		`{"storageToken":"legacy-token","projectId":123,"tokenDetail":{"id":"token-id","isMasterToken":false,"isCustomRoleToken":true,"owner":{"id":123,"name":"Project 123"}}}`,
	)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, deleteSourceURL(ts), nil)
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
