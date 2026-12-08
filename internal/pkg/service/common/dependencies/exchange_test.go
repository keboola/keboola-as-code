package dependencies

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
