package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

type authzAnswer string

func (a authzAnswer) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader(`{"catalogRevision":1,"enforced":true,"results":[` +
			`{"action":"stream:source:manage","decision":"` + string(a) + `"}]}`)),
		Request: req,
	}, nil
}

// A person with custom roles only whom Connection denies gets 403 on a route of a branch before Stream reads or records
// the branch. The scope which gives the logs their project is built for them too.
func TestStreamServer_CustomRolesDeniedBeforeTheBranch(t *testing.T) {
	t.Parallel()

	identity := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(identity, []byte("identity"), 0o600))

	for _, decision := range []string{"deny", "allow"} {
		apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, t.Context(), func(c *config.Config) {
			c.API.KubernetesTokenPath = identity
			c.API.AuthzCheck.Enabled = true
			c.API.AuthzCheck.TrustedProxies = []string{"10.0.0.0/8"}
		}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: authzAnswer(decision)}))

		var branchReads atomic.Int32
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet, "https://connection.keboola.local/v2/storage/tokens/verify",
			httpmock.NewJsonResponderOrPanic(http.StatusOK, keboola.Token{
				ID:                "token-custom",
				IsCustomRoleToken: true,
				Owner:             keboola.TokenOwner{ID: 123, Features: keboola.Features{"authz-compatible"}},
			}),
		)
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet, `=~/v2/storage/dev-branches`,
			func(*http.Request) (*http.Response, error) {
				branchReads.Add(1)
				return httpmock.NewStringResponse(http.StatusInternalServerError, `{}`), nil
			},
		)
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet, "https://connection.keboola.local/v2/storage/?exclude=components",
			httpmock.NewJsonResponderOrPanic(http.StatusOK,
				&keboola.Index{Services: keboola.Services{}, Features: keboola.Features{}}),
		)
		ts := httptest.NewServer(NewServer(t.Context(), apiScp, mock.TestConfig()).Handler)
		t.Cleanup(ts.Close)

		req, err := http.NewRequestWithContext(
			t.Context(), http.MethodPost, ts.URL+"/v1/branches/default/sources",
			strings.NewReader(`{"name":"my source","type":"http"}`),
		)
		require.NoError(t, err)
		req.Header.Set(StorageTokenHeader, "123-456-abc")
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = ""
		resp, err := ts.Client().Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		if decision == "deny" {
			assert.Equal(t, http.StatusForbidden, resp.StatusCode, string(body))
			assert.Zero(t, branchReads.Load(), "the branch is not touched")
			assert.Contains(t, mock.DebugLogger().AllMessages(), `"stream.projectId":"123"`)
		} else {
			assert.Positive(t, branchReads.Load(), "an allowed request goes on to the branch: %s", body)
		}
	}
}
