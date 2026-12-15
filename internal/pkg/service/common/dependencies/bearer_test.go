package dependencies

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// capturedRequest records the auth-relevant headers of one intercepted request.
type capturedRequest struct {
	url           string
	authorization string
	projectID     string
}

// jsonResponse answers with a JSON body and an application/json Content-Type — the SDK
// only decodes the response into the result struct when the Content-Type says JSON.
func jsonResponse(status int, body []byte) *http.Response {
	resp := httpmock.NewBytesResponse(status, body)
	resp.Header.Set("Content-Type", "application/json")
	return resp
}

// headerRecorder returns an httpmock responder that records the Authorization and
// X-KBC-ProjectId headers of every matched request and answers with the given JSON body.
func headerRecorder(rec *sync.Map, body string) httpmock.Responder {
	return func(req *http.Request) (*http.Response, error) {
		rec.Store(req.URL.String(), capturedRequest{
			url:           req.URL.String(),
			authorization: req.Header.Get("Authorization"),
			projectID:     req.Header.Get("X-KBC-ProjectId"),
		})
		return jsonResponse(http.StatusOK, []byte(body)), nil
	}
}

// bearerTokenDetail is the token detail returned by the mocked tokens/verify. Its owner
// project matches the X-KBC-ProjectId used in the tests, as Connection returns the token
// detail for the requested project; NewProjectDepsFromBearer rejects a mismatch.
func bearerTokenDetail(projectID int) keboola.Token {
	return keboola.Token{
		ID:       "token-bearer-1",
		IsMaster: true,
		Owner:    keboola.TokenOwner{ID: projectID, Name: fmt.Sprintf("Project %d", projectID)},
	}
}

func registerBearerVerifyResponder(t *testing.T, m Mocked, rec *sync.Map, detail keboola.Token) {
	t.Helper()
	raw, err := json.Marshal(detail)
	require.NoError(t, err)
	m.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", m.StorageAPIHost()),
		func(req *http.Request) (*http.Response, error) {
			rec.Store("tokens/verify", capturedRequest{
				url:           req.URL.String(),
				authorization: req.Header.Get("Authorization"),
				projectID:     req.Header.Get("X-KBC-ProjectId"),
			})
			return jsonResponse(http.StatusOK, raw), nil
		},
	)
}

func TestNewProjectDepsFromBearer_SendsBearerAndProjectOnEveryRequest(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	const projectID = 6789
	var rec sync.Map
	registerBearerVerifyResponder(t, m, &rec, bearerTokenDetail(projectID))
	// The SDK resolves cross-service base URLs from the Storage API index, so the index
	// must advertise the queue and scheduler services for the calls below (the default
	// mocked index already does).
	m.MockedHTTPTransport().RegisterResponder(http.MethodGet, `=~^https://mocked\.transport\.http/v2/storage/branch/`, headerRecorder(&rec, `[]`))
	m.MockedHTTPTransport().RegisterResponder(http.MethodGet, `=~^https://queue\.mocked\.transport\.http/`, headerRecorder(&rec, `[]`))
	m.MockedHTTPTransport().RegisterResponder(http.MethodGet, `=~^https://scheduler\.mocked\.transport\.http/`, headerRecorder(&rec, `[]`))

	scope, err := NewProjectDepsFromBearer(ctx, m, "kbc_at_secret", projectID, WithoutMasterToken())
	require.NoError(t, err)

	// The project comes from the X-KBC-ProjectId value.
	assert.Equal(t, keboola.ProjectID(projectID), scope.ProjectID())

	// Storage API call.
	_, err = scope.KeboolaProjectAPI().ListBucketsRequest(1).Send(ctx)
	require.NoError(t, err)
	// Cross-service calls: job-queue and scheduler.
	_, err = scope.KeboolaProjectAPI().SearchJobsDetailRequest().Send(ctx)
	require.NoError(t, err)
	_, err = scope.KeboolaProjectAPI().ListSchedulesRequest().Send(ctx)
	require.NoError(t, err)

	// Every request -- the tokens/verify call, the Storage call, and the queue and
	// scheduler calls -- must carry both the bearer and the project header.
	count := 0
	rec.Range(func(_, v any) bool {
		got := v.(capturedRequest)
		assert.Equal(t, "Bearer kbc_at_secret", got.authorization, "Authorization header on %s", got.url)
		assert.Equal(t, "6789", got.projectID, "X-KBC-ProjectId header on %s", got.url)
		count++
		return true
	})
	assert.Equal(t, 4, count, "expected verify + storage + queue + scheduler requests to be captured")
}

func TestNewProjectDepsFromBearer_AcceptsAuthorizationHeaderValue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	var rec sync.Map
	registerBearerVerifyResponder(t, m, &rec, bearerTokenDetail(6789))

	scope, err := NewProjectDepsFromBearer(ctx, m, "Bearer kbc_pat_secret", 6789, WithoutMasterToken())
	require.NoError(t, err)
	require.NotNil(t, scope)

	v, ok := rec.Load("tokens/verify")
	require.True(t, ok)
	got := v.(capturedRequest)
	assert.Equal(t, "Bearer kbc_pat_secret", got.authorization, "the bearer must not be double-prefixed")
	assert.Equal(t, "6789", got.projectID)
}

func TestNewProjectDepsFromBearer_InvalidProjectID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	for _, pid := range []int{0, -1} {
		_, err := NewProjectDepsFromBearer(ctx, m, "kbc_at_secret", pid)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid project ID")
		// Input-validation failures are client errors (400), not upstream 5xx.
		assert.Equal(t, http.StatusBadRequest, BearerProjectScopeErrorStatusCode(ctx, err))
		assert.Equal(t, http.StatusBadRequest, svcerrors.HTTPCodeFrom(err))
	}
}

func TestNewProjectDepsFromBearer_EmptyToken(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	for _, token := range []string{"", "  ", "Bearer "} {
		_, err := NewProjectDepsFromBearer(ctx, m, token, 6789)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "bearer token must not be empty")
		// Input-validation failures are client errors (400), not upstream 5xx.
		assert.Equal(t, http.StatusBadRequest, BearerProjectScopeErrorStatusCode(ctx, err))
		assert.Equal(t, http.StatusBadRequest, svcerrors.HTTPCodeFrom(err))
	}
}

func TestNewProjectDepsFromBearer_MasterTokenRequired(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	var rec sync.Map
	nonMaster := bearerTokenDetail(6789)
	nonMaster.IsMaster = false
	registerBearerVerifyResponder(t, m, &rec, nonMaster)

	// Without WithoutMasterToken the token detail's IsMaster=false is enforced.
	_, err := NewProjectDepsFromBearer(ctx, m, "kbc_at_secret", 6789)
	require.Error(t, err)
	assert.Equal(t, "a master token of a project administrator is required", err.Error())

	// With WithoutMasterToken the same detail builds a scope.
	scope, err := NewProjectDepsFromBearer(ctx, m, "kbc_at_secret", 6789, WithoutMasterToken())
	require.NoError(t, err)
	assert.Equal(t, keboola.ProjectID(6789), scope.ProjectID())
}

// TestNewProjectDepsFromBearer_ProjectMismatchRejected: when tokens/verify called with
// X-KBC-ProjectId returns a token detail whose owner project differs from the requested
// project, the mismatch is rejected instead of building a scope whose telemetry would
// attribute the request to the wrong project.
func TestNewProjectDepsFromBearer_ProjectMismatchRejected(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	var rec sync.Map
	registerBearerVerifyResponder(t, m, &rec, bearerTokenDetail(111))

	_, err := NewProjectDepsFromBearer(ctx, m, "kbc_at_secret", 6789, WithoutMasterToken())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not match the requested project ID")
	assert.Equal(t, http.StatusForbidden, BearerProjectScopeErrorStatusCode(ctx, err))
}

func TestNewProjectDepsFromBearer_VerifyFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMocked(t, ctx)

	m.MockedHTTPTransport().RegisterResponder(
		http.MethodGet,
		fmt.Sprintf("%s/v2/storage/tokens/verify", m.StorageAPIHost()),
		httpmock.NewJsonResponderOrPanic(http.StatusUnauthorized, map[string]string{"error": "invalid token"}),
	)

	_, err := NewProjectDepsFromBearer(ctx, m, "kbc_at_secret", 6789, WithoutMasterToken())
	require.Error(t, err)
	assert.Equal(t, http.StatusUnauthorized, BearerProjectScopeErrorStatusCode(ctx, err))
}

func TestEnsureBearerPrefix(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "Bearer kbc_at_x", ensureBearerPrefix("kbc_at_x"))
	assert.Equal(t, "Bearer kbc_at_x", ensureBearerPrefix("Bearer kbc_at_x"))
	assert.Equal(t, "Bearer kbc_at_x", ensureBearerPrefix("  bearer   kbc_at_x  "))
	assert.Equal(t, "Bearer BearerToken", ensureBearerPrefix("BearerToken"), "no space: not a scheme prefix")
	assert.Empty(t, ensureBearerPrefix(""))
	assert.Empty(t, ensureBearerPrefix("Bearer "))
}

func TestBearerProjectScopeErrorStatusCode(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// Credential-class upstream statuses relay as-is; MasterTokenRequiredError
	// carries StatusCode 401, so it stays 401.
	assert.Equal(t, http.StatusUnauthorized, BearerProjectScopeErrorStatusCode(ctx, MasterTokenRequiredError{}))
	assert.Equal(t, http.StatusUnauthorized, BearerProjectScopeErrorStatusCode(ctx, statusError{http.StatusUnauthorized}))
	assert.Equal(t, http.StatusForbidden, BearerProjectScopeErrorStatusCode(ctx, statusError{http.StatusForbidden}))
	assert.Equal(t, http.StatusTooManyRequests, BearerProjectScopeErrorStatusCode(ctx, statusError{http.StatusTooManyRequests}))
	// Client errors (400) relay as-is, matching StorageTokenExchangeError.ClientStatusCode().
	assert.Equal(t, http.StatusBadRequest, BearerProjectScopeErrorStatusCode(ctx, statusError{http.StatusBadRequest}))
	// Upstream 5xx and errors without an HTTP response (status 0, transport
	// failures) are upstream failures, not invalid credentials.
	assert.Equal(t, http.StatusBadGateway, BearerProjectScopeErrorStatusCode(ctx, statusError{http.StatusInternalServerError}))
	assert.Equal(t, http.StatusBadGateway, BearerProjectScopeErrorStatusCode(ctx, statusError{0}))
	assert.Equal(t, http.StatusBadGateway, BearerProjectScopeErrorStatusCode(ctx, assert.AnError))
	// Context errors keep their own mapping, even wrapped inside an SDK error:
	// a request deadline must surface as 408, never as a credential 401.
	assert.Equal(t, http.StatusRequestTimeout, BearerProjectScopeErrorStatusCode(ctx, context.DeadlineExceeded))
	assert.Equal(t, http.StatusRequestTimeout, BearerProjectScopeErrorStatusCode(ctx, errors.Errorf("request GET failed: timeout after (deadline) 30s: %w", context.DeadlineExceeded)))
	assert.Equal(t, svcerrors.StatusClientClosedRequest, BearerProjectScopeErrorStatusCode(ctx, context.Canceled))
	assert.Equal(t, svcerrors.StatusClientClosedRequest, BearerProjectScopeErrorStatusCode(ctx, errors.Wrap(context.Canceled, "request failed")))

	// An in-flight cancel is rewritten by the SDK's handleSendError to
	// fmt.Errorf("canceled after %s", ...) without %w, so errors.Is on the error
	// alone fails; the canceled request context must still map the error to 499.
	canceledCtx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	cancel(context.Canceled)
	assert.Equal(t, svcerrors.StatusClientClosedRequest, BearerProjectScopeErrorStatusCode(canceledCtx, errors.Errorf("canceled after %s", 5*time.Millisecond)))
	assert.Equal(t, svcerrors.StatusClientClosedRequest, BearerProjectScopeErrorStatusCode(canceledCtx, errors.Errorf(`request GET "/v2/storage/tokens/verify" failed: canceled after %s`, 5*time.Millisecond)))
	// Same for a request deadline hit mid-flight: 408, never a credential 401.
	deadlineCtx, cancelDeadline := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), context.DeadlineExceeded)
	defer cancelDeadline()
	assert.Equal(t, http.StatusRequestTimeout, BearerProjectScopeErrorStatusCode(deadlineCtx, errors.Errorf("timeout after %s", 30*time.Second)))
	// A live context does not mask a credential-class status carried by the error.
	assert.Equal(t, http.StatusUnauthorized, BearerProjectScopeErrorStatusCode(ctx, statusError{http.StatusUnauthorized}))
	// ...and a late cancel/deadline on the context does not override a definitive
	// status carried by the error either: the error is checked before ctx.Err().
	assert.Equal(t, http.StatusUnauthorized, BearerProjectScopeErrorStatusCode(canceledCtx, statusError{http.StatusUnauthorized}))
	assert.Equal(t, http.StatusForbidden, BearerProjectScopeErrorStatusCode(canceledCtx, statusError{http.StatusForbidden}))
	assert.Equal(t, http.StatusBadRequest, BearerProjectScopeErrorStatusCode(deadlineCtx, statusError{http.StatusBadRequest}))
	assert.Equal(t, http.StatusBadGateway, BearerProjectScopeErrorStatusCode(canceledCtx, statusError{http.StatusInternalServerError}))
}

type statusError struct{ code int }

func (e statusError) Error() string   { return "status error" }
func (e statusError) StatusCode() int { return e.code }
