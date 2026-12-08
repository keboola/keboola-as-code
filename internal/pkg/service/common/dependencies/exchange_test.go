package dependencies

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/filesystem"
	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver"
)

func TestIsProgrammaticToken(t *testing.T) {
	t.Parallel()
	assert.True(t, IsProgrammaticToken("kbc_at_secret"))
	assert.True(t, IsProgrammaticToken("kbc_pat_secret"))
	assert.True(t, IsProgrammaticToken("Bearer kbc_at_secret"))
	assert.False(t, IsProgrammaticToken("regular-storage-token"))
	assert.False(t, IsProgrammaticToken(""))
}

func TestConnectionURL(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "https://connection.keboola.com", connectionURL("connection.keboola.com"))
	assert.Equal(t, "https://connection.keboola.com", connectionURL("https://connection.keboola.com"))
	assert.Equal(t, "http://127.0.0.1:8080", connectionURL("http://127.0.0.1:8080"))
}

func TestExchangeProgrammaticToken_NoConfig(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := NewMocked(t, ctx)

	// Empty service account token path disables the feature.
	_, err := ExchangeProgrammaticToken(ctx, d, "", "kbc_at_secret", 12345)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not configured")

	// The failure must surface as a client error (400), not the default 500 — otherwise
	// an unsupported-auth request gets logged at Error level and alerted on.
	assert.Equal(t, http.StatusBadRequest, svcerrors.HTTPCodeFrom(err))
}

// fakeAuthBridgeResolver is a test double for Connection's auth-bridge resolver endpoint
// (POST /manage/internal/auth-bridge/resolve-storage-token). It answers with a fixed legacy
// token and the given token detail, and records the request for later assertions.
type fakeAuthBridgeResolver struct {
	server *httptest.Server

	path             string
	method           string
	subjectToken     string
	saAuthorization  string
	requestProjectID int
}

const fakeResolvedLegacyToken = "legacy-storage-token-12345"

func newFakeAuthBridgeResolver(t *testing.T, detail keboola.Token) *fakeAuthBridgeResolver {
	t.Helper()
	r := &fakeAuthBridgeResolver{}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.path = req.URL.Path
		r.method = req.Method
		r.subjectToken = req.Header.Get("X-Subject-Token")
		r.saAuthorization = req.Header.Get("X-Kubernetes-Authorization")
		var body struct {
			ProjectID int `json:"projectId"`
		}
		_ = json.NewDecoder(req.Body).Decode(&body)
		r.requestProjectID = body.ProjectID

		rawDetail, err := json.Marshal(detail)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"storageToken": fakeResolvedLegacyToken,
			"projectId":    body.ProjectID,
			"tokenId":      detail.ID,
			"tokenDetail":  json.RawMessage(rawDetail),
		})
	}))
	t.Cleanup(r.server.Close)
	return r
}

// writeServiceAccountToken writes a dummy projected ServiceAccount token file and returns
// its path, so ExchangeProgrammaticToken gets past the empty saTokenPath guard.
func writeServiceAccountToken(t *testing.T) string {
	t.Helper()
	path := filesystem.Join(t.TempDir(), "sa-token")
	require.NoError(t, os.WriteFile(path, []byte("test-service-account-token"), 0o600))
	return path
}

// TestExchangeProgrammaticToken_Match: with a ServiceAccount token path configured, the
// programmatic token is exchanged via the (faked) auth-bridge resolver, and when the
// resolved token detail belongs to the requested project the scope is built from it.
func TestExchangeProgrammaticToken_Match(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const projectID = 6789
	resolver := newFakeAuthBridgeResolver(t, keboola.Token{
		ID:       "token-exchanged-1",
		IsMaster: true,
		Owner:    keboola.TokenOwner{ID: projectID, Name: "Project 6789"},
	})
	// The exchanger resolves against prjScp.StorageAPIHost(), so point it at the fake
	// resolver; the Storage API calls of the built scope still go through the mocked
	// transport registered for the same host.
	d := NewMocked(t, ctx, WithMockedStorageAPIHost(resolver.server.URL))
	saTokenPath := writeServiceAccountToken(t)

	scope, err := ExchangeProgrammaticToken(ctx, d, saTokenPath, "kbc_at_secret", projectID)
	require.NoError(t, err)
	assert.Equal(t, keboola.ProjectID(projectID), scope.ProjectID())
	assert.Equal(t, fakeResolvedLegacyToken, scope.StorageAPIToken().Token, "the scope uses the legacy token resolved by the exchange")

	// The resolver was called with the subject bearer, the ServiceAccount token, and the
	// target project in the request body.
	assert.Equal(t, http.MethodPost, resolver.method)
	assert.Equal(t, "/manage/internal/auth-bridge/resolve-storage-token", resolver.path)
	assert.Equal(t, "Bearer kbc_at_secret", resolver.subjectToken)
	assert.Equal(t, "Bearer test-service-account-token", resolver.saAuthorization)
	assert.Equal(t, projectID, resolver.requestProjectID)
}

// TestExchangeProgrammaticToken_ProjectMismatchRejected: when the resolver returns a token
// detail whose owner project differs from the requested project ID, the exchange is
// rejected with 403 instead of building a scope whose telemetry would attribute the
// request to the wrong project.
func TestExchangeProgrammaticToken_ProjectMismatchRejected(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	resolver := newFakeAuthBridgeResolver(t, keboola.Token{
		ID:       "token-exchanged-1",
		IsMaster: true,
		Owner:    keboola.TokenOwner{ID: 111, Name: "Project 111"},
	})
	d := NewMocked(t, ctx, WithMockedStorageAPIHost(resolver.server.URL))
	saTokenPath := writeServiceAccountToken(t)

	_, err := ExchangeProgrammaticToken(ctx, d, saTokenPath, "kbc_at_secret", 6789)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not match the requested project ID")
	assert.Equal(t, http.StatusForbidden, svcerrors.HTTPCodeFrom(err), "the project mismatch must surface as 403, not the default 500")
// newResolverDeps returns mocked dependencies whose Storage API host is a fake
// Connection answering the auth-bridge resolver with the given status and body.
func newResolverDeps(t *testing.T, status int, body string) (Mocked, string) {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	saTokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(saTokenPath, []byte("sa-jwt"), 0o600))

	return NewMocked(t, t.Context(), WithMockedStorageAPIHost(server.URL)), saTokenPath
}

// The bridge's named refusal reaches the person: status 403 and Connection's
// code and message in the text the error writer puts into the response.
func TestExchangeProgrammaticToken_ShowsBridgeRefusal(t *testing.T) {
	t.Parallel()

	d, saTokenPath := newResolverDeps(t, http.StatusForbidden,
		`{"error":"The identity acts through custom roles and has no Storage token to resolve for this service.","code":"manage.authBridge.roleTokenScopeRequired","status":"error"}`,
	)

	_, err := ExchangeProgrammaticToken(t.Context(), d, saTokenPath, "kbc_pat_secret", 123)
	require.Error(t, err)
	assert.Equal(t, http.StatusForbidden, svcerrors.HTTPCodeFrom(err))

	recorder := httptest.NewRecorder()
	errWriter := httpserver.NewErrorWriter(d.Logger(), "stream.", "stream-")
	errWriter.WriteWithStatusCode(t.Context(), recorder, err)

	assert.Equal(t, http.StatusForbidden, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "manage.authBridge.roleTokenScopeRequired")
	assert.Contains(t, recorder.Body.String(), "acts through custom roles")
	assert.NotContains(t, recorder.Body.String(), "kbc_pat_secret")
}

// A token of a custom role that the resolver does hand out is not a master
// token, so the project scope refuses it with masterTokenRequired. A master
// token (a member with a built-in role) works as before.
func TestProjectScope_MasterTokenRequired(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		token         keboola.Token
		expectedError bool
	}{
		"master token":           {token: keboola.Token{Token: "t", IsMaster: true}},
		"limited token":          {token: keboola.Token{Token: "t"}, expectedError: true},
		"token of a custom role": {token: keboola.Token{Token: "t", IsCustomRoleToken: true}, expectedError: true},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			d := NewMocked(t, t.Context())
			_, err := newProjectScope(t.Context(), d, tc.token)
			if !tc.expectedError {
				require.NoError(t, err)
				return
			}

			require.ErrorAs(t, err, &MasterTokenRequiredError{})
			assert.Equal(t, http.StatusUnauthorized, svcerrors.HTTPCodeFrom(err))
			assert.Equal(t, "masterTokenRequired", MasterTokenRequiredError{}.ErrorName())
		})
	}
}
