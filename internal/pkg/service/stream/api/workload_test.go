package api

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

// unsignedJWT is a synthetic token: only its subject matters to the service.
func unsignedJWT(subject string) string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + subject + `"}`))
	return "eyJhbGciOiJub25lIn0." + payload + ".signature"
}

// A Kubernetes workload token is refused before anything reads the credential headers, so it is never sent on. Other
// credentials reach the Storage API as before.
func TestStreamServer_WorkloadTokens(t *testing.T) {
	t.Parallel()

	workload := unsignedJWT("system:serviceaccount:namespace:name")
	const refusedCode = `"error": "auth.podIdentityRefused"`
	const invalidHeader = `"error": "stream.api.invalidStorageApiToken"`

	const storage, authorization = "X-StorageApi-Token", "Authorization"

	cases := map[string]struct {
		headers map[string]string
		status  int
		body    string
		passed  bool
	}{
		"storage header":                {map[string]string{storage: workload}, 403, refusedCode, false},
		"storage header, bearer":        {map[string]string{storage: "Bearer " + workload}, 403, refusedCode, false},
		"storage header, two values":    {map[string]string{storage: workload + "," + workload}, 403, refusedCode, false},
		"storage header, a fourth part": {map[string]string{storage: workload + ".x"}, 403, refusedCode, false},
		"authorization, two values": {
			map[string]string{authorization: "Bearer " + workload + "," + workload}, 403, refusedCode, false,
		},
		"authorization, a fourth part":  {map[string]string{authorization: "Bearer " + workload + ".x"}, 403, refusedCode, false},
		"storage header, padded claims": {map[string]string{storage: padded(workload)}, 403, refusedCode, false},
		"authorization, padded claims":  {map[string]string{authorization: "Bearer " + padded(workload)}, 403, refusedCode, false},
		"shortest claims":               {map[string]string{storage: unsignedJWT("system:serviceaccount:")}, 403, refusedCode, false},
		// The token is found after another value too, not only where the claims are the second part.
		"storage header, after another value": {map[string]string{storage: "123-456-abc," + workload}, 403, refusedCode, false},
		"authorization, after another value": {
			map[string]string{authorization: "Bearer 123-456-abc," + workload}, 403, refusedCode, false,
		},
		"storage header, extra words": {map[string]string{storage: "x Bearer " + workload}, 403, refusedCode, false},
		"authorization":               {map[string]string{authorization: "Bearer " + workload}, 403, refusedCode, false},
		"authorization, no scheme":    {map[string]string{authorization: workload}, 403, refusedCode, false},
		"next to a storage token": {
			map[string]string{storage: "123-456-abc", authorization: "Bearer " + workload}, 401, "", true,
		},
		"next to an empty storage header": {
			map[string]string{storage: "", authorization: "Bearer " + workload}, 403, refusedCode, false,
		},
		"three words":   {map[string]string{storage: "x Bearer abc"}, 401, invalidHeader, false},
		"other scheme":  {map[string]string{storage: "x abc"}, 401, invalidHeader, false},
		"storage token": {map[string]string{storage: "123-456-abc"}, 401, "", true},
		"OAuth token":   {map[string]string{storage: "Bearer " + unsignedJWT("42")}, 401, "", true},
		// A programmatic token takes its own path, which answers 400 on a server with no identity of its own.
		"session token":         {map[string]string{authorization: "Bearer kbc_at_secret"}, 400, "", false},
		"personal access token": {map[string]string{storage: "Bearer kbc_pat_secret"}, 400, "", false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			apiScp, mock := streamDeps.NewMockedAPIScope(t, t.Context())
			var verifications atomic.Int32
			mock.MockedHTTPTransport().RegisterResponder(
				http.MethodGet, "https://connection.keboola.local/v2/storage/tokens/verify",
				func(*http.Request) (*http.Response, error) {
					verifications.Add(1)
					// A JSON error, as the Storage API answers: its status is what the service passes on.
					return httpmock.NewJsonResponse(http.StatusUnauthorized, map[string]string{"error": "Invalid access token"})
				},
			)
			ts := httptest.NewServer(NewServer(t.Context(), apiScp, mock.TestConfig()).Handler)
			t.Cleanup(ts.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1/branches/default/sources", nil)
			require.NoError(t, err)
			for header, value := range tc.headers {
				req.Header.Set(header, value)
			}
			req.Header.Set(middleware.ProjectIDHeader, "123")
			resp, err := ts.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			assert.NotContains(t, string(body), workload)
			assert.Equal(t, tc.passed, verifications.Load() > 0)
			// The mocked Storage API refuses every credential which reaches it, hence 401 where one passes.
			assert.Equal(t, tc.status, resp.StatusCode, string(body))
			assert.Contains(t, string(body), tc.body)
			if tc.body != refusedCode {
				assert.NotContains(t, string(body), refusedCode)
			}
			if tc.body != invalidHeader {
				assert.NotContains(t, string(body), invalidHeader)
			}
		})
	}
}

// A public route reads no credential, so it answers a request with a workload token as any other, and the token is not
// sent to the Storage API.
func TestStreamServer_WorkloadTokensOnPublicRoutes(t *testing.T) {
	t.Parallel()

	workload := unsignedJWT("system:serviceaccount:namespace:name")
	apiScp, mock := streamDeps.NewMockedAPIScope(t, t.Context())
	var verifications atomic.Int32
	mock.MockedHTTPTransport().RegisterResponder(
		http.MethodGet, "https://connection.keboola.local/v2/storage/tokens/verify",
		func(*http.Request) (*http.Response, error) {
			verifications.Add(1)
			return httpmock.NewStringResponse(http.StatusUnauthorized, `{}`), nil
		},
	)
	ts := httptest.NewServer(NewServer(t.Context(), apiScp, mock.TestConfig()).Handler)
	t.Cleanup(ts.Close)

	get := func(path string, headers map[string]string) (int, string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+path, nil)
		require.NoError(t, err)
		for header, value := range headers {
			req.Header.Set(header, value)
		}
		resp, err := ts.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(body)
	}

	for _, path := range []string{"/", "/v1", "/health-check", "/v1/documentation", "/v1/documentation/openapi.json"} {
		want, _ := get(path, nil)
		require.Less(t, want, http.StatusBadRequest, path)
		for _, headers := range []map[string]string{
			{"Authorization": "Bearer " + workload},
			{StorageTokenHeader: workload},
		} {
			status, body := get(path, headers)
			assert.Equal(t, want, status, "%s %v: %s", path, headers, body)
		}
	}
	assert.Zero(t, verifications.Load(), "nothing of a workload token is sent")

	// A header which is refused where a credential is read is not refused here.
	for _, path := range []string{"/v1", "/health-check"} {
		status, body := get(path, map[string]string{StorageTokenHeader: "x Bearer abc"})
		assert.Equal(t, http.StatusOK, status, "%s: %s", path, body)
	}
}

// padded adds base64 padding to the claims of a JWT, to two characters where none is missing.
func padded(jwt string) string {
	parts := strings.Split(jwt, ".")
	parts[1] += strings.Repeat("=", 4-len(parts[1])%4)
	return strings.Join(parts, ".")
}
