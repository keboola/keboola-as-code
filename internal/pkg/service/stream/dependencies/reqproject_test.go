package dependencies

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// requestCtxWithProjectHeader returns a context carrying an in-flight HTTP request
// with the X-KBC-ProjectId header set to 6789, as the RequestInfo middleware would set up.
func requestCtxWithProjectHeader(t *testing.T) (ctx context.Context) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	req.Header.Set(middleware.ProjectIDHeader, "6789")
	middleware.RequestInfo()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx = r.Context()
	})).ServeHTTP(httptest.NewRecorder(), req)
	require.NotNil(t, ctx)
	return ctx
}

// TestResolveProjectScope_BearerProjectScopeCombinations folds the
// BearerProjectScope x ForceAuthBridgeExchange combinations (including (false, true))
// into one table-driven test. A working tokens/verify responder is registered in every
// case, so a combination only succeeds when the bearer builder is actually selected;
// the auth-bridge exchange fails because the ServiceAccount token file does not exist.
func TestResolveProjectScope_BearerProjectScopeCombinations(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name               string
		bearerProjectScope bool
		forceExchange      bool
		wantBearerBuilder  bool
	}{
		{name: "bearer on, no force -> bearer builder", bearerProjectScope: true, forceExchange: false, wantBearerBuilder: true},
		{name: "bearer on, forced -> auth-bridge exchange", bearerProjectScope: true, forceExchange: true, wantBearerBuilder: false},
		{name: "bearer off, no force -> auth-bridge exchange", bearerProjectScope: false, forceExchange: false, wantBearerBuilder: false},
		{name: "bearer off, forced -> auth-bridge exchange", bearerProjectScope: false, forceExchange: true, wantBearerBuilder: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := requestCtxWithProjectHeader(t)
			apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
				c.API.BearerProjectScope = tc.bearerProjectScope
				c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
			})
			pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

			assert.Equal(t, tc.bearerProjectScope, apiScp.BearerProjectScope())

			// If the bearer builder were (wrongly) selected, tokens/verify would
			// answer with a master token of project 6789 and the call would succeed.
			registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 6789, Name: "Project 6789"}})

			var opts []ProjectRequestScopeOption
			if tc.forceExchange {
				opts = append(opts, ForceAuthBridgeExchange())
			}

			prjReqScp, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret", opts...)
			if tc.wantBearerBuilder {
				require.NoError(t, err)
				assert.Equal(t, keboola.ProjectID(6789), prjReqScp.ProjectID(), "the project comes from the X-KBC-ProjectId header")
			} else {
				require.Error(t, err, "the auth-bridge exchange must be used, not the bearer builder, even with a working tokens/verify responder")
				assert.Nil(t, prjReqScp)
			}
		})
	}
}

// TestResolveProjectScope_BearerProjectScopeExplicitlyOff: with the bearer builder
// disabled, a programmatic token takes the auth-bridge exchange path (which fails
// here because no ServiceAccount token path is configured).
func TestResolveProjectScope_BearerProjectScopeExplicitlyOff(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t)
	apiScp, _ := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = false
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.False(t, apiScp.BearerProjectScope())

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not configured", "with the builder off the exchange path is used")
}

// TestResolveProjectScope_ForceAuthBridgeExchange: the sink/source token-mutating
// endpoints force the auth-bridge exchange for a programmatic token even when the
// bearer builder is on by default, because sink tasks persist a Storage token.
func TestResolveProjectScope_ForceAuthBridgeExchange(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.True(t, apiScp.BearerProjectScope(), "the bearer project-scope builder is on by default")

	// Even with a working tokens/verify responder, the forced exchange path must be
	// used — it fails here because the ServiceAccount token file does not exist.
	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 6789, Name: "Project 6789"}})

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret", ForceAuthBridgeExchange())
	require.Error(t, err, "the forced auth-bridge exchange must be used, not the bearer builder")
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
	// No index mock here: the bearer project-scope builder reuses the public API that
	// verified the token, so it does not reload GET /v2/storage/?exclude=components.
}

// TestResolveProjectScope_BearerProjectScope covers the second project-scope builder
// (API.BearerProjectScope): the bearer is verified via tokens/verify with the
// X-KBC-ProjectId header — no auth-bridge exchange — and the scope then reports the
// project from the header.
func TestResolveProjectScope_BearerProjectScope(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.True(t, apiScp.BearerProjectScope())

	// tokens/verify called with the bearer answers with a master token detail for the
	// requested project (owner project 6789 == the X-KBC-ProjectId header).
	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 6789, Name: "Project 6789"}})

	prjReqScp, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.NoError(t, err)
	assert.Equal(t, keboola.ProjectID(6789), prjReqScp.ProjectID(), "the project comes from the X-KBC-ProjectId header")
}

// TestResolveProjectScope_BearerProjectScopeWithKubernetesTokenPath: the likely rollout
// setup configures BOTH BearerProjectScope=true and a non-empty KubernetesTokenPath (the
// projected ServiceAccount token the auth-bridge exchange would use). The flag must still
// win: the bearer pass-on path (tokens/verify) is taken and the auth-bridge exchange is
// NOT called, so a change gating the flag on an empty token path cannot silently disable
// it while the resolver tests stay green.
func TestResolveProjectScope_BearerProjectScopeWithKubernetesTokenPath(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/var/run/secrets/tokens/serviceaccount-token"
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.True(t, apiScp.BearerProjectScope())
	assert.NotEmpty(t, apiScp.KubernetesTokenPath(), "the rollout setup also configures the auth-bridge ServiceAccount token path")

	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}

	// Tripwire: if the auth-bridge exchange is attempted despite the flag, fail loudly.
	authBridgeURL := fmt.Sprintf("%s/manage/internal/auth-bridge/resolve-storage-token", host)
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodPost,
		authBridgeURL,
		func(req *http.Request) (*http.Response, error) {
			t.Error("the auth-bridge exchange must NOT be called when BearerProjectScope is enabled, even with KubernetesTokenPath set")
			return httpmock.NewStringResponse(http.StatusInternalServerError, `{"error":"auth-bridge must not be called"}`), nil
		},
	)

	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 6789, Name: "Project 6789"}})

	transport := mock.MockedHTTPTransport()
	transport.ZeroCallCounters()

	prjReqScp, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.NoError(t, err)
	assert.Equal(t, keboola.ProjectID(6789), prjReqScp.ProjectID(), "the bearer pass-on path was taken: the project comes from the X-KBC-ProjectId header")

	// The only HTTP call was tokens/verify; the auth-bridge exchange endpoint was never hit.
	verifyURL := fmt.Sprintf("%s/v2/storage/tokens/verify", host)
	assert.Equal(t, 1, transport.GetTotalCallCount(), "exactly one HTTP call: tokens/verify")
	assert.Equal(t, 1, transport.GetCallCountInfo()[http.MethodGet+" "+verifyURL], "tokens/verify was called once")
	assert.Zero(t, transport.GetCallCountInfo()[http.MethodPost+" "+authBridgeURL], "the auth-bridge exchange was never called")
}

// TestResolveProjectScope_BearerProjectScopeMasterTokenRequired: the bearer builder
// keeps the stream master-token requirement, read from the verified token detail.
func TestResolveProjectScope_BearerProjectScopeMasterTokenRequired(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: false, Owner: keboola.TokenOwner{ID: 6789, Name: "Project 6789"}})

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	assert.Equal(t, "a master token of a project administrator is required", err.Error())
	assert.Equal(t, http.StatusUnauthorized, svcerrors.HTTPCodeFrom(err), "the mapped status must reach the response, not default to 500")
}

// requestCtxWithoutProjectHeader returns a context carrying an in-flight HTTP request
// without the X-KBC-ProjectId header, as a legacy-token client would send.
func requestCtxWithoutProjectHeader(t *testing.T) (ctx context.Context) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	middleware.RequestInfo()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx = r.Context()
	})).ServeHTTP(httptest.NewRecorder(), req)
	require.NotNil(t, ctx)
	return ctx
}

// registerIndexResponder mocks the Storage API index reload (without components) that
// the legacy verify path performs when it builds the authorized API. The bearer
// project-scope builder does not need it: it reuses the public API that verified the token.
func registerIndexResponder(t *testing.T, mock Mocked) {
	t.Helper()
	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/?exclude=components", host),
		httpmock.NewJsonResponderOrPanic(http.StatusOK, &keboola.Index{Services: keboola.Services{}, Features: keboola.Features{}}),
	)
}

// TestResolveProjectScope_BearerProjectScopeLegacyToken: with BearerProjectScope
// enabled, a legacy Storage token (not kbc_at_*/kbc_pat_*) and no X-KBC-ProjectId
// header still takes the normal verify path — enabling the flag cannot break
// legacy-token authentication.
func TestResolveProjectScope_BearerProjectScopeLegacyToken(t *testing.T) {
	t.Parallel()
	ctx := requestCtxWithoutProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))

	assert.True(t, apiScp.BearerProjectScope())
	assert.Empty(t, middleware.ProjectIDFromHeader(ctx), "this request carries no X-KBC-ProjectId header")

	// The legacy token is verified via tokens/verify and the project comes from the
	// token detail itself (owner project 4321). The legacy path then reloads the Storage
	// API index to build the authorized API.
	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-legacy-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 4321, Name: "Project 4321"}})
	registerIndexResponder(t, mock)

	prjReqScp, err := NewProjectRequestScope(ctx, pubReqScp, "legacy-storage-token")
	require.NoError(t, err)
	assert.Equal(t, keboola.ProjectID(4321), prjReqScp.ProjectID(), "the project comes from the legacy token itself")
}

// registerVerifyStatusResponder mocks tokens/verify to answer with the given HTTP status,
// as Connection would for an invalid token (401), no project access (403), rate limiting
// (429), or an upstream failure (500).
func registerVerifyStatusResponder(t *testing.T, mock Mocked, status int) {
	t.Helper()
	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", host),
		httpmock.NewJsonResponderOrPanic(status, map[string]string{"error": fmt.Sprintf("status %d", status)}),
	)
}

// newBearerProjectScopeRequestScope builds a NewProjectRequestScope call with the bearer
// project-scope builder enabled and the X-KBC-ProjectId header set to 6789.
func newBearerProjectScopeRequestScope(t *testing.T) (context.Context, PublicRequestScope, Mocked) {
	t.Helper()
	ctx := requestCtxWithProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
	})
	return ctx, NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)), mock
}

// TestNewProjectRequestScope_BearerErrorStatusMapped: failures from the bearer builder
// pass through NewProjectRequestScope wrapped with the status from
// BearerProjectScopeErrorStatusCode, so HTTPCodeFrom returns the intended 401/403/429/502
// instead of the default 500.
func TestNewProjectRequestScope_BearerErrorStatusMapped(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		upstreamStatus int
		expectedCode   int
	}{
		{http.StatusUnauthorized, http.StatusUnauthorized},
		{http.StatusForbidden, http.StatusForbidden},
		{http.StatusTooManyRequests, http.StatusTooManyRequests},
		{http.StatusInternalServerError, http.StatusBadGateway},
	} {
		ctx, pubReqScp, mock := newBearerProjectScopeRequestScope(t)
		registerVerifyStatusResponder(t, mock, tc.upstreamStatus)

		_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
		require.Error(t, err)
		assert.Equal(t, tc.expectedCode, svcerrors.HTTPCodeFrom(err),
			"upstream tokens/verify status %d must map to %d through NewProjectRequestScope", tc.upstreamStatus, tc.expectedCode)
	}
}

// TestNewProjectRequestScope_BearerProjectMismatchStatus: a tokens/verify detail whose
// owner project differs from the X-KBC-ProjectId header is rejected, and the mapped status
// (403) reaches the response through NewProjectRequestScope.
func TestNewProjectRequestScope_BearerProjectMismatchStatus(t *testing.T) {
	t.Parallel()

	ctx, pubReqScp, mock := newBearerProjectScopeRequestScope(t)
	registerVerifyDetailResponder(t, mock, keboola.Token{ID: "token-bearer-1", IsMaster: true, Owner: keboola.TokenOwner{ID: 111, Name: "Project 111"}})

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not match the requested project ID")
	assert.Equal(t, http.StatusForbidden, svcerrors.HTTPCodeFrom(err))
}

// registerVerifyErrorResponder mocks tokens/verify to fail with the given error, as a
// transport failure or a context error surfacing from the SDK's send path would.
func registerVerifyErrorResponder(t *testing.T, mock Mocked, err error) {
	t.Helper()
	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", host),
		httpmock.NewErrorResponder(err),
	)
}

// TestNewProjectRequestScope_BearerVerifyDeadlineMapsToRequestTimeout: the stream HTTP
// server puts a deadline on the request context; when the tokens/verify call hits it,
// the SDK error still wraps context.DeadlineExceeded, and the error returned by
// NewProjectRequestScope must surface as HTTP 408 via HTTPCodeFrom — never as 401
// Unauthorized stamped by the status wrapper.
func TestNewProjectRequestScope_BearerVerifyDeadlineMapsToRequestTimeout(t *testing.T) {
	t.Parallel()

	baseCtx := requestCtxWithProjectHeader(t)
	apiScp, mock := NewMockedAPIScopeWithConfig(t, baseCtx, func(c *config.Config) {
		c.API.BearerProjectScope = true
		c.API.KubernetesTokenPath = "/nonexistent/service-account-token"
	})
	pubReqScp := NewPublicRequestScope(apiScp, httptest.NewRequestWithContext(baseCtx, http.MethodGet, "/", nil))

	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", host),
		func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done() // tokens/verify blocks until the request deadline fires
			return nil, req.Context().Err()
		},
	)

	// A deadline on the request context, like the stream HTTP server's request timeout.
	ctx, cancel := context.WithTimeoutCause(baseCtx, 100*time.Millisecond, errors.New("test request deadline"))
	defer cancel()

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, http.StatusRequestTimeout, svcerrors.HTTPCodeFrom(err),
		"a tokens/verify failure that hit the request deadline must map to 408, not 401")
}

// TestNewProjectRequestScope_BearerVerifyRequestCanceledMapsToClientClosed: when the
// client disconnects, the request context is canceled and the tokens/verify call fails
// with context.Canceled; the error from NewProjectRequestScope must surface as 499
// (client closed request) via HTTPCodeFrom — never as 401.
func TestNewProjectRequestScope_BearerVerifyRequestCanceledMapsToClientClosed(t *testing.T) {
	t.Parallel()

	baseCtx, pubReqScp, _ := newBearerProjectScopeRequestScope(t)

	ctx, cancel := context.WithCancelCause(baseCtx)
	cancel(context.Canceled) // the client disconnected before tokens/verify answered

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, svcerrors.StatusClientClosedRequest, svcerrors.HTTPCodeFrom(err),
		"a canceled request must map to 499, not 401")
}

// TestNewProjectRequestScope_BearerVerifyInFlightCancelMapsToClientClosed: when the client
// disconnects while tokens/verify is still in flight, the SDK's handleSendError rewrites
// the transport's context.Canceled to fmt.Errorf("canceled after %s", ...) without %w, so
// errors.Is(err, context.Canceled) fails on the returned error. The request context is the
// reliable signal for the cancel; the error from NewProjectRequestScope must surface as 499
// (client closed request) via HTTPCodeFrom — never as 502.
func TestNewProjectRequestScope_BearerVerifyInFlightCancelMapsToClientClosed(t *testing.T) {
	t.Parallel()

	baseCtx, pubReqScp, mock := newBearerProjectScopeRequestScope(t)

	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	var once sync.Once
	inFlight := make(chan struct{})
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", host),
		func(req *http.Request) (*http.Response, error) {
			once.Do(func() { close(inFlight) })
			<-req.Context().Done() // tokens/verify blocks until the in-flight request is canceled
			return nil, req.Context().Err()
		},
	)

	ctx, cancel := context.WithCancelCause(baseCtx)
	defer cancel(nil)
	go func() {
		<-inFlight
		cancel(context.Canceled) // the client disconnected before tokens/verify answered
	}()

	_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
	require.Error(t, err)
	assert.Equal(t, svcerrors.StatusClientClosedRequest, svcerrors.HTTPCodeFrom(err),
		"an in-flight tokens/verify cancel must map to 499, not 502")
}

// TestNewProjectRequestScope_BearerVerifyTransportAndDeadlineErrors: a deadline error
// wrapped by the SDK send path and a plain transport failure from tokens/verify keep
// their own mapping through NewProjectRequestScope — 408 and 502 — never 401.
func TestNewProjectRequestScope_BearerVerifyTransportAndDeadlineErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		verifyErr    error
		expectedCode int
	}{
		{
			name:         "context deadline wrapped by the SDK send path",
			verifyErr:    errors.Errorf(`request GET "/v2/storage/tokens/verify" failed: timeout after (deadline) 30s: %w`, context.DeadlineExceeded),
			expectedCode: http.StatusRequestTimeout,
		},
		{
			name:         "transport failure",
			verifyErr:    errors.New(`request GET "/v2/storage/tokens/verify" failed: dial tcp: connection refused`),
			expectedCode: http.StatusBadGateway,
		},
	} {
		ctx, pubReqScp, mock := newBearerProjectScopeRequestScope(t)
		registerVerifyErrorResponder(t, mock, tc.verifyErr)

		_, err := NewProjectRequestScope(ctx, pubReqScp, "kbc_at_secret")
		require.Error(t, err, tc.name)
		assert.Equal(t, tc.expectedCode, svcerrors.HTTPCodeFrom(err),
			"%s: tokens/verify failure must map to %d through NewProjectRequestScope, not 401", tc.name, tc.expectedCode)
	}
}
