package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	goa "goa.design/goa/v3/pkg"
	"goa.design/goa/v3/security"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// connectionAddress is where the mocked host of the Storage API, which has no scheme, is asked.
const connectionAddress = "https://connection.keboola.local"

// fakeAuthz answers the authorization check.
type fakeAuthz struct {
	status int
	body   string

	// address is where the check must be asked, connectionAddress when empty.
	address string

	// exchanged is the token detail the exchange of a programmatic token answers with.
	exchanged *keboola.Token

	mu       sync.Mutex
	bodies   []string
	subjects []string
}

func (f *fakeAuthz) RoundTrip(req *http.Request) (*http.Response, error) {
	// A real transport sends nothing for a request whose context is done.
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	want := f.address
	if want == "" {
		want = connectionAddress
	}
	if address := req.URL.Scheme + "://" + req.URL.Host; address != want {
		return nil, errors.Errorf("asked %q instead of %q", address, want)
	}
	body, _ := io.ReadAll(req.Body)
	status, answer := f.status, f.body
	exchange := strings.HasSuffix(req.URL.Path, "/auth-bridge/resolve-storage-token")
	switch {
	case exchange && isCustomRolesOnly(*f.exchanged):
		// Stream has no scope of role tokens, and a role without rights in Storage gets none with it.
		status, answer = http.StatusForbidden, `{"code":"authz.roleTokenScopeRequired"}`
	case exchange:
		detail, err := json.Marshal(f.exchanged)
		if err != nil {
			return nil, err
		}
		status, answer = http.StatusOK,
			`{"storageToken":"1-2-exchanged","projectId":6789,"tokenDetail":`+string(detail)+`}`
	default:
		f.mu.Lock()
		f.bodies = append(f.bodies, string(body))
		f.subjects = append(f.subjects, req.Header.Get("X-Subject-Token"))
		f.mu.Unlock()
	}

	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(answer)),
		Request:    req,
	}, nil
}

func (f *fakeAuthz) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies...)
}

func answering(decision string) *fakeAuthz {
	return &fakeAuthz{status: http.StatusOK, body: `{"catalogRevision":1,"enforced":true,"results":[` +
		`{"action":"stream:source:manage","decision":"` + decision + `"}]}`}
}

func customRoleToken(features ...string) keboola.Token {
	return keboola.Token{
		ID:                "token-custom",
		IsCustomRoleToken: true,
		Owner:             keboola.TokenOwner{ID: 6789, Name: "Project 6789", Features: features},
	}
}

func guestMasterToken(features ...string) keboola.Token {
	return keboola.Token{
		ID:       "token-guest",
		IsMaster: true,
		Admin:    &keboola.TokenAdmin{Role: "guest"},
		Owner:    keboola.TokenOwner{ID: 6789, Name: "Project 6789", Features: features},
	}
}

// authenticate runs APIKeyAuth of one method for a Storage token with the given detail.
func authenticate(
	t *testing.T, enabled bool, connection *fakeAuthz, token keboola.Token, method string,
) (*service, context.Context, error) {
	t.Helper()

	return authenticateWith(t, enabled, connection, token, method, "1-2-secret")
}

// authenticateWith runs APIKeyAuth with the given credential, whose token detail is token.
func authenticateWith(
	t *testing.T, enabled bool, connection *fakeAuthz, token keboola.Token, method, credential string,
) (*service, context.Context, error) {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.7:4000"
	req.Header.Set(middleware.ProjectIDHeader, "6789")
	connection.exchanged = &token
	var ctx context.Context
	middleware.RequestInfo()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx = r.Context()
	})).ServeHTTP(httptest.NewRecorder(), req)

	identity := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(identity, []byte("identity"), 0o600))

	apiScp, mock := dependencies.NewMockedAPIScopeWithConfig(t, ctx, func(c *config.Config) {
		c.API.KubernetesTokenPath = identity
		c.API.AuthzCheck.Enabled = enabled
		c.API.AuthzCheck.TrustedProxies = []string{"10.0.0.0/8"}
	}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: connection}))

	host := mock.StorageAPIHost()
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "https://" + host
	}
	raw, err := json.Marshal(token)
	require.NoError(t, err)
	mock.MockedHTTPTransport().RegisterResponder(http.MethodGet, host+"/v2/storage/tokens/verify",
		func(*http.Request) (*http.Response, error) {
			resp := httpmock.NewBytesResponse(http.StatusOK, raw)
			resp.Header.Set("Content-Type", "application/json")
			return resp, nil
		})
	mock.MockedHTTPTransport().RegisterResponder(http.MethodGet, host+"/v2/storage/?exclude=components",
		httpmock.NewJsonResponderOrPanic(http.StatusOK,
			&keboola.Index{Services: keboola.Services{}, Features: keboola.Features{}}))

	ctx = context.WithValue(ctx, dependencies.PublicRequestScopeCtxKey,
		dependencies.NewPublicRequestScope(apiScp, req.WithContext(ctx)))
	ctx = context.WithValue(ctx, goa.MethodKey, method)

	svc := &service{adminError: assert.AnError}
	outCtx, err := svc.APIKeyAuth(ctx, credential, &security.APIKeyScheme{Name: "storage-api-token"})
	if err != nil {
		return svc, ctx, err
	}
	return svc, outCtx, nil
}

func statusOf(t *testing.T, err error) int {
	t.Helper()
	require.Error(t, err)
	var withStatus svcerrors.WithStatusCode
	require.ErrorAs(t, err, &withStatus)
	return withStatus.StatusCode()
}

// Every method of the API is classified on purpose: what may change or delete a sink credential is refused to a person
// with custom roles only, and only the listed methods of sources are open.
func TestOpensToCustomRoles(t *testing.T) {
	t.Parallel()

	open := []string{
		"ListSources", "ListDeletedSources", "GetSource", "GetSourceSettings", "TestSource", "ListSourceVersions",
		"SourceVersionDetail", "GetTask", "CreateSource", "UpdateSource", "UpdateSourceSettings", "RotateSourceSecret",
		"RollbackSourceVersion", "DeleteSource", "UndeleteSource", "EnableSource", "DisableSource",
		"SourceStatisticsClear", "AggregationSources",
	}
	refused := []string{
		"ApiRootIndex", "ApiVersionIndex", "HealthCheck",
		"CreateSink", "GetSink", "GetSinkSettings", "ListSinks", "ListDeletedSinks", "UpdateSink", "UpdateSinkSettings",
		"DeleteSink", "UndeleteSink", "EnableSink", "DisableSink", "SinkStatisticsTotal", "SinkStatisticsFiles",
		"SinkStatisticsClear", "ListSinkVersions", "SinkVersionDetail", "RollbackSinkVersion",
	}

	// A renamed or a new method of the API has to be listed on one of the sides.
	assert.ElementsMatch(t, api.MethodNames[:], append(append([]string{}, open...), refused...))

	for _, method := range open {
		assert.True(t, opensToCustomRoles(method), method)
		// An operation which cascades to sinks is exchanged for everybody but a person with custom roles only.
		assert.Equal(t, cascadesToSinks(method), requiresStorageTokenExchange(method), method)
	}
	for _, method := range append(refused, "UnknownMethod", "") {
		assert.False(t, opensToCustomRoles(method), method)
	}
}

func TestAPIKeyAuth_CustomRoles(t *testing.T) {
	t.Parallel()

	const enforced = kbauthz.FeatureCompatible
	cases := []struct {
		name       string
		enabled    bool
		token      keboola.Token
		method     string
		connection *fakeAuthz
		status     int
		calls      int
	}{
		{"read allowed", true, customRoleToken(enforced), "GetSource", answering("allow"), 0, 1},
		{"read denied", true, customRoleToken(enforced), "ListSources", answering("deny"), 403, 1},
		{"read without answer", true, customRoleToken(enforced), "GetSource", &fakeAuthz{status: 500, body: `{}`}, 503, 1},
		{"write denied before its branch", true, customRoleToken(enforced), "CreateSource", answering("deny"), 403, 1},
		{"write allowed", true, customRoleToken(enforced), "UpdateSource", answering("allow"), 0, 1},
		{"sink refused", true, customRoleToken(enforced), "CreateSink", answering("allow"), 403, 0},
		{"delete allowed", true, customRoleToken(enforced), "DeleteSource", answering("allow"), 0, 1},
		{"delete denied", true, customRoleToken(enforced), "DeleteSource", answering("deny"), 403, 1},
		{"disable denied", true, customRoleToken(enforced), "DisableSource", answering("deny"), 403, 1},
		{"enable denied", true, customRoleToken(enforced), "EnableSource", answering("deny"), 403, 1},
		{"undelete denied", true, customRoleToken(enforced), "UndeleteSource", answering("deny"), 403, 1},
		{"statistics clear denied", true, customRoleToken(enforced), "SourceStatisticsClear", answering("deny"), 403, 1},
		{"aggregation denied", true, customRoleToken(enforced), "AggregationSources", answering("deny"), 403, 1},
		{"write without answer", true, customRoleToken(enforced), "UpdateSource", &fakeAuthz{status: 500, body: `{}`}, 503, 1},
		{"switched off", false, customRoleToken(enforced), "GetSource", answering("allow"), 401, 0},
		{"legacy project", true, customRoleToken(), "GetSource", answering("allow"), 401, 0},
		{"shadow project", true, customRoleToken(kbauthz.FeatureShadow), "GetSource", answering("allow"), 401, 0},
		{"other limited token", true, keboola.Token{
			ID: "t", Owner: keboola.TokenOwner{ID: 6789, Features: keboola.Features{enforced}},
		}, "GetSource", answering("allow"), 401, 0},
		{"master token reads", true, guestMasterToken(enforced), "GetSource", answering("deny"), 0, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := authenticate(t, tc.enabled, tc.connection, tc.token, tc.method)

			if tc.status == 0 {
				require.NoError(t, err)
			} else {
				assert.Equal(t, tc.status, statusOf(t, err), "%v", err)
			}
			assert.Len(t, tc.connection.calls(), tc.calls)
		})
	}
}

func TestAuthorizeWrite(t *testing.T) {
	t.Parallel()

	const enforced = kbauthz.FeatureCompatible
	cases := []struct {
		name       string
		enabled    bool
		token      keboola.Token
		connection *fakeAuthz
		status     int
		calls      int
	}{
		{"allow opens a guest", true, guestMasterToken(enforced), answering("allow"), 0, 1},
		{"deny", true, guestMasterToken(enforced), answering("deny"), 403, 1},
		{"custom role allowed", true, customRoleToken(enforced), answering("allow"), 0, 1},
		{"refused credential", true, guestMasterToken(enforced), &fakeAuthz{
			status: 401, body: `{"code":"authz.subjectInvalid"}`,
		}, 401, 1},
		{"no answer", true, guestMasterToken(enforced), &fakeAuthz{status: 500, body: `{}`}, 503, 1},
		{"legacy by the role", true, guestMasterToken(), answering("allow"), 403, 0},
		{"switched off by the role", false, guestMasterToken(enforced), answering("allow"), 403, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			svc, ctx, err := authenticate(t, tc.enabled, tc.connection, tc.token, "GetSource")
			require.NoError(t, err)
			d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)

			err = svc.authorizeWrite(ctx, d)

			if tc.status == 0 {
				require.NoError(t, err)
			} else {
				assert.Equal(t, tc.status, statusOf(t, err), "%v", err)
			}
			if tc.status == http.StatusUnauthorized {
				var named svcerrors.WithName
				require.ErrorAs(t, err, &named)
				assert.Equal(t, "unauthorized", named.ErrorName())
			}
			calls := tc.connection.calls()
			require.Len(t, calls, tc.calls)
			if tc.calls > 0 {
				assert.JSONEq(t,
					`{"projectId":6789,"clientIp":"203.0.113.7","checks":[{"action":"stream:source:manage"}]}`, calls[0])
			}
		})
	}
}

// A person with custom roles only comes with a programmatic token, verified as a bearer on the endpoints of sources.
// The endpoints of sinks exchange it.
func TestAPIKeyAuth_CustomRolesWithProgrammaticToken(t *testing.T) {
	t.Parallel()

	const pat = "kbc_pat_secret"
	cases := []struct {
		method  string
		enabled bool
		status  int
		calls   int
	}{
		{method: "GetSource", enabled: true, calls: 1},
		{method: "CreateSource", enabled: true, calls: 1},
		{method: "CreateSink", enabled: true, status: 403},
		{method: "DeleteSource", enabled: true, calls: 1},
		{method: "DisableSource", enabled: true, calls: 1},
		{method: "EnableSource", enabled: true, calls: 1},
		{method: "UndeleteSource", enabled: true, calls: 1},
		{method: "SourceStatisticsClear", enabled: true, calls: 1},
		{method: "AggregationSources", enabled: true, calls: 1},
		{method: "GetSource", status: 401},
		{method: "CreateSource", status: 401},
		{method: "CreateSink", status: 403},
		{method: "DeleteSource", status: 403},
	}

	for _, tc := range cases {
		connection := answering("allow")
		token := customRoleToken(kbauthz.FeatureCompatible)

		svc, ctx, err := authenticateWith(t, tc.enabled, connection, token, tc.method, pat)

		if tc.status == 0 {
			require.NoError(t, err, tc.method)
		} else {
			assert.Equal(t, tc.status, statusOf(t, err), "%s: %v", tc.method, err)
		}
		assert.Len(t, connection.calls(), tc.calls, tc.method)

		if tc.method == "CreateSource" && tc.enabled {
			d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)
			require.NoError(t, svc.authorizeWrite(ctx, d))
			assert.Equal(t, []string{"Bearer " + pat}, connection.subjects)
		}
		if tc.method == "GetSource" && tc.enabled {
			assert.Equal(t, []string{"Bearer " + pat}, connection.subjects)
		}
	}
}

// A member of the project runs an operation which cascades to sinks with an exchanged token, as every other one of sinks.
func TestAPIKeyAuth_ARoleHolderIsExchangedForACascade(t *testing.T) {
	t.Parallel()

	for _, method := range []string{"DeleteSource", "DisableSource", "EnableSource", "UndeleteSource"} {
		_, ctx, err := authenticateWith(t, true, answering("allow"),
			guestMasterToken(kbauthz.FeatureCompatible), method, "kbc_pat_secret")
		require.NoError(t, err, method)
		d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)
		assert.Equal(t, "1-2-exchanged", d.StorageAPIToken().Token, method)
	}
}

// A change of a source is announced by an event which Connection takes from custom roles only outside a protected
// default branch, so it is not made where the event would be lost.
func TestAPIKeyAuth_CustomRolesProtectedDefaultBranch(t *testing.T) {
	t.Parallel()

	token := customRoleToken(kbauthz.FeatureCompatible, "protected-default-branch")

	for _, method := range []string{"CreateSource", "DeleteSource", "DisableSource", "EnableSource", "UndeleteSource"} {
		_, _, err := authenticate(t, true, answering("allow"), token, method)
		assert.Equal(t, http.StatusForbidden, statusOf(t, err), "%s: %v", method, err)
	}

	// What sends no event stays open.
	for _, method := range []string{"UpdateSource", "RotateSourceSecret", "GetSource"} {
		_, _, err := authenticate(t, true, answering("allow"), token, method)
		require.NoError(t, err, method)
	}

	// A master token is not concerned.
	_, _, err := authenticate(t, true, answering("allow"),
		guestMasterToken(kbauthz.FeatureCompatible, "protected-default-branch"), "CreateSource")
	require.NoError(t, err)
}

// An operation which touches a sink is exchanged for a Storage token. Connection is asked about the credential the
// person sent, never about the exchanged one.
func TestAuthorizeWrite_SendsTheReceivedProgrammaticToken(t *testing.T) {
	t.Parallel()

	const pat = "kbc_pat_secret"
	connection := answering("allow")
	svc, ctx, err := authenticateWith(
		t, true, connection, guestMasterToken(kbauthz.FeatureCompatible), "CreateSink", pat,
	)
	require.NoError(t, err)
	d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)
	require.Equal(t, "1-2-exchanged", d.StorageAPIToken().Token, "the request works with the exchanged token")

	require.NoError(t, svc.authorizeWrite(ctx, d))

	assert.Equal(t, []string{"Bearer " + pat}, connection.subjects)
}

// A caller who left, or whose deadline passed, is answered as for any other request, not as a failure of the check.
func TestAuthorizeWrite_TheCallerLeft(t *testing.T) {
	t.Parallel()

	svc, ctx, err := authenticate(
		t, true, answering("allow"), guestMasterToken(kbauthz.FeatureCompatible), "GetSource",
	)
	require.NoError(t, err)
	d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)

	canceled, cancel := context.WithCancelCause(ctx)
	cancel(errors.New("the caller left"))
	require.ErrorIs(t, svc.authorizeWrite(canceled, d), context.Canceled)

	late, cancelLate := context.WithDeadlineCause(ctx, time.Unix(0, 0), errors.New("too late"))
	defer cancelLate()
	require.ErrorIs(t, svc.authorizeWrite(late, d), context.DeadlineExceeded)
}

// The writes are exactly the operations which call authorizeWrite, every one of them a method of the API.
func TestIsWrite(t *testing.T) {
	t.Parallel()

	writes := make([]string, 0, len(writeHandlers()))
	for _, h := range writeHandlers() {
		writes = append(writes, h.name)
	}
	var listed []string
	for _, method := range api.MethodNames {
		if isWrite(method) {
			listed = append(listed, method)
		}
	}
	assert.ElementsMatch(t, writes, listed)
}

// In an enforced project a change is asked about in the authentication, also for a master token, and once only.
func TestAPIKeyAuth_AsksAboutAChangeOnce(t *testing.T) {
	t.Parallel()

	token := guestMasterToken(kbauthz.FeatureCompatible)
	_, _, err := authenticate(t, true, answering("deny"), token, "CreateSource")
	assert.Equal(t, http.StatusForbidden, statusOf(t, err), "%v", err)

	connection := answering("allow")
	svc, ctx, err := authenticate(t, true, connection, token, "CreateSource")
	require.NoError(t, err)
	d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)
	require.NoError(t, svc.authorizeWrite(ctx, d))
	assert.Len(t, connection.calls(), 1)

	// Outside an enforced project the operation decides by the rule, as with the check switched off.
	for _, features := range [][]string{nil, {kbauthz.FeatureShadow}} {
		connection = answering("deny")
		_, _, err = authenticate(t, true, connection, guestMasterToken(features...), "CreateSource")
		require.NoError(t, err)
		assert.Empty(t, connection.calls())
	}
}

// In a Shadow project the role decides a change, whatever Connection answers, which is only asked beside it.
func TestAuthorizeWrite_Shadow(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		role    string
		answer  string
		allowed bool
	}{
		"a guest whom Connection would allow":   {role: "guest", answer: "allow"},
		"an administrator whom it would refuse": {role: "admin", answer: "deny", allowed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			token := guestMasterToken(kbauthz.FeatureShadow)
			token.Admin.Role = tc.role
			connection := answering(tc.answer)
			svc, ctx, err := authenticate(t, true, connection, token, "GetSource")
			require.NoError(t, err)
			d := ctx.Value(dependencies.ProjectRequestScopeCtxKey).(dependencies.ProjectRequestScope)

			err = svc.authorizeWrite(ctx, d)

			if tc.allowed {
				require.NoError(t, err)
			} else {
				assert.Equal(t, http.StatusForbidden, statusOf(t, err), "%v", err)
			}
			assert.Eventually(t, func() bool { return len(connection.calls()) == 1 }, 10*time.Second, 10*time.Millisecond,
				"Connection is asked beside the answer")
		})
	}
}
