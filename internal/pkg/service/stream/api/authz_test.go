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
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

type authzAnswer string

type countingTransport struct {
	calls *atomic.Int32
	next  http.RoundTripper
}

func (a authzAnswer) RoundTrip(req *http.Request) (*http.Response, error) {
	// Only the configured Connection answers, over HTTPS as its host names no scheme.
	if address := req.URL.Scheme + "://" + req.URL.Host; address != "https://connection.keboola.local" {
		return nil, errors.Errorf("asked %q", address)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader(`{"catalogRevision":1,"enforced":true,"results":[` +
			`{"action":"stream:source:manage","decision":"` + string(a) + `"}]}`)),
		Request: req,
	}, nil
}

// A caller whom Connection denies a change gets 403 on a route of a branch before Stream reads or records the branch,
// with custom roles only and with a master token alike. The scope which gives the logs their project is built too.
func TestStreamServer_CustomRolesDeniedBeforeTheBranch(t *testing.T) {
	t.Parallel()

	identity := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(identity, []byte("identity"), 0o600))

	custom := keboola.Token{ID: "token-custom", IsCustomRoleToken: true}
	guest := keboola.Token{ID: "token-guest", IsMaster: true, Admin: &keboola.TokenAdmin{Role: "guest"}}
	for _, tc := range []struct {
		token    keboola.Token
		decision string
	}{{custom, "deny"}, {custom, "allow"}, {guest, "deny"}, {guest, "allow"}} {
		decision, detail := tc.decision, tc.token
		detail.Owner = keboola.TokenOwner{ID: 123, Features: keboola.Features{"authz-compatible"}}
		apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, t.Context(), func(c *config.Config) {
			c.API.KubernetesTokenPath = identity
			c.API.AuthzCheck.Enabled = true
			c.API.AuthzCheck.TrustedProxies = []string{"10.0.0.0/8"}
		}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: authzAnswer(decision)}))

		var branchReads atomic.Int32
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet, "https://connection.keboola.local/v2/storage/tokens/verify",
			httpmock.NewJsonResponderOrPanic(http.StatusOK, detail),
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

// An allowed change asks Connection once on its way through the service: the operation takes over the answer of the
// authentication.
func TestStreamServer_AnAllowedChangeAsksOnce(t *testing.T) {
	t.Parallel()

	identity := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(identity, []byte("identity"), 0o600))

	custom := keboola.Token{ID: "token-custom", IsCustomRoleToken: true}
	guest := keboola.Token{ID: "token-guest", IsMaster: true, Admin: &keboola.TokenAdmin{Role: "guest"}}
	for _, detail := range []keboola.Token{custom, guest} {
		detail.Owner = keboola.TokenOwner{ID: 123, Features: keboola.Features{"authz-compatible"}}
		var asked atomic.Int32
		counted := countingTransport{calls: &asked, next: authzAnswer("allow")}
		apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, t.Context(), func(c *config.Config) {
			c.API.KubernetesTokenPath = identity
			c.API.AuthzCheck.Enabled = true
			c.API.AuthzCheck.TrustedProxies = []string{"10.0.0.0/8"}
		}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: counted}))
		branch := definition.Branch{
			BranchKey: key.BranchKey{ProjectID: 123, BranchID: 111}, IsDefault: true,
		}
		by := definition.ByFromToken(keboola.Token{ID: "1"})
		require.NoError(t, apiScp.DefinitionRepository().Branch().
			Create(&branch, apiScp.Clock().Now(), by).Do(t.Context()).Err())
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet, "https://connection.keboola.local/v2/storage/tokens/verify",
			httpmock.NewJsonResponderOrPanic(http.StatusOK, detail),
		)
		mock.MockedHTTPTransport().RegisterResponder(
			http.MethodGet, "https://connection.keboola.local/v2/storage/?exclude=components",
			httpmock.NewJsonResponderOrPanic(http.StatusOK,
				&keboola.Index{Services: keboola.Services{}, Features: keboola.Features{}}),
		)
		ts := httptest.NewServer(NewServer(t.Context(), apiScp, mock.TestConfig()).Handler)
		t.Cleanup(ts.Close)

		req, err := http.NewRequestWithContext(
			t.Context(), http.MethodPatch, ts.URL+"/v1/branches/default/sources/does-not-exist",
			strings.NewReader(`{"name":"x"}`),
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

		// The operation ran: it looked for the source.
		assert.Equal(t, http.StatusNotFound, resp.StatusCode, "%s: %s", detail.ID, body)
		assert.Equal(t, int32(1), asked.Load(), detail.ID)
	}
}

func (c countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	c.calls.Add(1)
	return c.next.RoundTrip(req)
}
