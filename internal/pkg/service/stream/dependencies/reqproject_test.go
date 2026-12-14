package dependencies

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
)

// requestCtxWithProjectHeader returns a context carrying an in-flight HTTP request
// with the given X-KBC-ProjectId header, as the RequestInfo middleware would set up.
func requestCtxWithProjectHeader(t *testing.T, projectID string) (ctx context.Context) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	req.Header.Set(middleware.ProjectIDHeader, projectID)
	middleware.RequestInfo()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx = r.Context()
	})).ServeHTTP(httptest.NewRecorder(), req)
	require.NotNil(t, ctx)
	return ctx
}

// TestResolveProjectScope_BearerProjectScopeOffByDefault: with the default config the
// bearer builder is off and a programmatic token takes the auth-bridge exchange path
// (which fails here because no ServiceAccount token path is configured).
func TestResolveProjectScope_BearerProjectScopeOffByDefault(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t, "6789")
	apiScp, _ := NewMockedAPIScope(t, ctx)
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.False(t, apiScp.BearerProjectScope(), "the bearer project-scope builder must be off by default")

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not configured", "by default the exchange path is used")
}

// registerVerifyDetailResponder mocks tokens/verify to answer with the given token detail.
func registerVerifyDetailResponder(t *testing.T, mock Mocked, detail keboola.Token) {
	t.Helper()
	raw, err := json.Marshal(detail)
	require.NoError(t, err)
	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", host),
		func(req *http.Request) (*http.Response, error) {
			resp := httpmock.NewBytesResponse(http.StatusOK, raw)
			resp.Header.Set("Content-Type", "application/json")
			return resp, nil
		},
	)
	// The authorized API built by the bearer project-scope builder reloads the Storage
	// API index (without components) on the same mocked transport.
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/?exclude=components", host),
		httpmock.NewJsonResponderOrPanic(http.StatusOK, &keboola.Index{Services: keboola.Services{}, Features: keboola.Features{}}),
	)
}

// TestResolveProjectScope_BearerProjectScope covers the second project-scope builder
// (API.BearerProjectScope): the bearer is verified via tokens/verify with the
// X-KBC-ProjectId header — no auth-bridge exchange — and the scope then reports the
// project from the header.
func TestResolveProjectScope_BearerProjectScope(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t, "6789")
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.True(t, apiScp.BearerProjectScope())

	// tokens/verify called with the bearer answers with a master token detail whose
	// owner project (12345) differs from the X-KBC-ProjectId header (6789).
	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 12345, Name: "Project 12345"}})

	prjReqScp, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.NoError(t, err)
	assert.Equal(t, keboola.ProjectID(6789), prjReqScp.ProjectID(), "the project comes from the X-KBC-ProjectId header")
}

// TestResolveProjectScope_BearerProjectScopeMasterTokenRequired: the bearer builder
// keeps the stream master-token requirement, read from the verified token detail.
func TestResolveProjectScope_BearerProjectScopeMasterTokenRequired(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t, "6789")
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: false, Owner: keboola.TokenOwner{ID: 12345, Name: "Project 12345"}})

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	assert.Equal(t, "a master token of a project administrator is required", err.Error())
}
