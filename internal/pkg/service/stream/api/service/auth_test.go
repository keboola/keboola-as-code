package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goa "goa.design/goa/v3/pkg"
	"goa.design/goa/v3/security"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

// TestRequiresStorageTokenExchange pins the exact goa.MethodKey values (as set by the
// generated HTTP server, see gen/http/stream/server/server.go) that select
// ForceAuthBridgeExchange vs pass-through bearer. The test is driven by Goa's
// generated api.MethodNames, so an endpoint renamed or added via `goa gen` fails
// here when it is not classified. Every endpoint that touches tokenForSink/deleteToken
// on KeboolaProjectAPI for a Keboola table sink - directly or via the source->sink
// cascade - must be classified as true; all other generated methods must be in the
// bearer-safe allowlist in requiresStorageTokenExchange.
func TestRequiresStorageTokenExchange(t *testing.T) {
	t.Parallel()

	// Endpoints that mutate a sink Storage token (tokenForSink/deleteToken),
	// including the source endpoints that cascade to their sinks.
	tokenMutating := []string{
		"CreateSink", "UpdateSink", "DeleteSink",
		"EnableSink", "DisableSink", "UndeleteSink",
		"UpdateSinkSettings", "RollbackSinkVersion",
		"EnableSource", "DisableSource", "DeleteSource", "UndeleteSource",
	}

	// Every listed method must still exist in the generated service.
	for _, m := range tokenMutating {
		assert.True(t, slices.Contains(api.MethodNames[:], m), "listed method %s no longer exists in api.MethodNames", m)
	}

	// Every generated method must be classified: token-mutating -> true,
	// everything else must be allowlisted as bearer-safe -> false. A generated
	// method that is unclassified (missing from both lists) fails this check.
	seen := make(map[string]bool, len(api.MethodNames))
	for _, m := range api.MethodNames {
		assert.False(t, seen[m], "duplicate method %s in api.MethodNames", m)
		seen[m] = true
		assert.Equal(t, slices.Contains(tokenMutating, m), requiresStorageTokenExchange(m), "method %s", m)
	}

	// Unknown/empty methods fail closed: they must select the exchange.
	assert.True(t, requiresStorageTokenExchange(""))
	assert.True(t, requiresStorageTokenExchange("UnknownMethod"))
}

// TestAPIKeyAuth_MethodKeyWiring is a boundary test for (*service).APIKeyAuth: it
// exercises the goa.MethodKey -> ForceAuthBridgeExchange() wiring end to end, with
// the method key set for both a token-mutating and a bearer-safe endpoint.
func TestAPIKeyAuth_MethodKeyWiring(t *testing.T) {
	t.Parallel()

	scheme := &security.APIKeyScheme{Name: "storage-api-token"}

	// apiKeyAuthCtx builds the context the generated HTTP server sets up before
	// calling APIKeyAuth: RequestInfo middleware, the public request scope, and
	// the goa method key.
	apiKeyAuthCtx := func(t *testing.T, method string, modifyConfig func(*config.Config)) (context.Context, dependencies.Mocked) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.Header.Set(middleware.ProjectIDHeader, "6789")
		var ctx context.Context
		middleware.RequestInfo()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			ctx = r.Context()
		})).ServeHTTP(httptest.NewRecorder(), req)
		require.NotNil(t, ctx)

		apiScp, mock := dependencies.NewMockedAPIScopeWithConfig(t, ctx, modifyConfig)
		pubReqScp := dependencies.NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))
		ctx = context.WithValue(ctx, dependencies.PublicRequestScopeCtxKey, pubReqScp)
		ctx = context.WithValue(ctx, goa.MethodKey, method)
		return ctx, mock
	}

	// registerVerifyDetailResponder mocks tokens/verify plus the Storage API index
	// reload, so the bearer project-scope builder can succeed.
	registerVerifyDetailResponder := func(t *testing.T, mock dependencies.Mocked) {
		t.Helper()
		raw, err := json.Marshal(keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 6789, Name: "Project 6789"}})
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
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet,
			fmt.Sprintf("%s/v2/storage/?exclude=components", host),
			httpmock.NewJsonResponderOrPanic(http.StatusOK, &keboola.Index{Services: keboola.Services{}, Features: keboola.Features{}}),
		)
	}

	// enableProgrammaticTokens turns on the bearer builder (default) and sets a
	// ServiceAccount token path, so programmatic tokens are accepted and the
	// bearer builder would succeed if it were (wrongly) selected.
	enableProgrammaticTokens := func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
	}

	t.Run("token-mutating method forces auth-bridge exchange", func(t *testing.T) {
		t.Parallel()
		ctx, mock := apiKeyAuthCtx(t, "CreateSink", enableProgrammaticTokens)
		registerVerifyDetailResponder(t, mock)

		svc := &service{}
		// Even with a working tokens/verify responder, the token-mutating
		// method must take the forced auth-bridge exchange, which fails here
		// because the ServiceAccount token file does not exist.
		_, err := svc.APIKeyAuth(ctx, "kbc_at_secret", scheme)
		require.Error(t, err, "CreateSink must force the auth-bridge exchange, not the bearer builder")
	})

	t.Run("bearer-safe method uses the bearer builder", func(t *testing.T) {
		t.Parallel()
		ctx, mock := apiKeyAuthCtx(t, "GetSink", enableProgrammaticTokens)
		registerVerifyDetailResponder(t, mock)

		svc := &service{}
		outCtx, err := svc.APIKeyAuth(ctx, "kbc_at_secret", scheme)
		require.NoError(t, err)
		assert.NotNil(t, outCtx.Value(dependencies.ProjectRequestScopeCtxKey), "GetSink must use the bearer project-scope builder")
		assert.NotNil(t, outCtx.Value(dependencies.KeboolaProjectAPICtxKey))
	})
}

func TestCauseCredential(t *testing.T) {
	t.Parallel()

	for token, expected := range map[string]string{
		"123-456-secret":        "123-456-secret",
		"kbc_at_secret":         "Bearer kbc_at_secret",
		"kbc_pat_secret":        "Bearer kbc_pat_secret",
		"Bearer kbc_pat_secret": "Bearer kbc_pat_secret",
		"bearer kbc_at_secret":  "Bearer kbc_at_secret",
	} {
		assert.Equal(t, expected, causeCredential(token), token)
	}
}
