package api

import (
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

// workloadCase is one request and what comes of it.
type workloadCase struct {
	headers map[string]string
	status  int
	body    string
	passed  bool
}

// unsignedJWT is a synthetic token: only its subject matters to the service.
func unsignedJWT(subject string) string {
	return jwtWithClaims(`{"sub":"` + subject + `"}`)
}

// jwtWithClaims is a synthetic token with the given bytes as its claims.
func jwtWithClaims(claims string) string {
	return "eyJhbGciOiJub25lIn0." + base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".signature"
}

// serviceAccountJWT is an unsigned token with the claims a Kubernetes ServiceAccount token carries, all made up.
func serviceAccountJWT() string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{` +
		`"aud":["https://cluster.example"],"exp":2000000000,"iat":1000000000,"nbf":1000000000,` +
		`"iss":"https://issuer.example","jti":"00000000-0000-0000-0000-000000000001",` +
		`"kubernetes.io":{"namespace":"namespace","node":{"name":"node","uid":"00000000-0000-0000-0000-000000000002"},` +
		`"pod":{"name":"pod","uid":"00000000-0000-0000-0000-000000000003"},` +
		`"serviceaccount":{"name":"name","uid":"00000000-0000-0000-0000-000000000004"},"warnafter":1000003600},` +
		`"sub":"system:serviceaccount:namespace:name"}`))
	return "eyJhbGciOiJSUzI1NiJ9." + payload + ".signature"
}

// A Kubernetes workload token is refused before anything reads the credential headers, so it is never sent on. Other
// credentials reach the Storage API as before.
func TestStreamServer_WorkloadTokens(t *testing.T) {
	t.Parallel()

	workload := serviceAccountJWT()
	const refusedCode = `"error": "auth.podIdentityRefused"`

	const storage, authorization = "X-StorageApi-Token", "Authorization"

	cases := map[string]workloadCase{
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
		"storage header, white space before claims": {
			map[string]string{storage: jwtWithClaims(" \t\r\n" + `{"sub":"system:serviceaccount:namespace:name"}`)}, 403, refusedCode, false,
		},
		// The token is found after another value too, not only where the claims are the second part.
		"storage header, after another value": {map[string]string{storage: "123-456-abc," + workload}, 403, refusedCode, false},
		"authorization, after another value": {
			map[string]string{authorization: "Bearer 123-456-abc," + workload}, 403, refusedCode, false,
		},
		// Without its signature the claims stand right before the comma which joins another value.
		"storage header, no signature, joined": {
			map[string]string{storage: strings.TrimSuffix(workload, ".signature") + ",x"}, 403, refusedCode, false,
		},
		"storage header, a later word": {map[string]string{storage: "x y " + workload}, 403, refusedCode, false},
		"storage header, extra words":  {map[string]string{storage: "x Bearer " + workload}, 403, refusedCode, false},
		"authorization":                {map[string]string{authorization: "Bearer " + workload}, 403, refusedCode, false},
		"authorization, no scheme":     {map[string]string{authorization: workload}, 403, refusedCode, false},
		"next to a storage token": {
			map[string]string{storage: "123-456-abc", authorization: "Bearer " + workload}, 401, "", true,
		},
		"next to an empty storage header": {
			map[string]string{storage: "", authorization: "Bearer " + workload}, 403, refusedCode, false,
		},
		"three words":   {map[string]string{storage: "x Bearer abc"}, 401, "", true},
		"other scheme":  {map[string]string{storage: "x abc"}, 401, "", true},
		"storage token": {map[string]string{storage: "123-456-abc"}, 401, "", true},
		// Claims long enough to be decoded, so that the subject is what lets the token pass.
		"OAuth token": {map[string]string{storage: "Bearer " + unsignedJWT("oauth-user-000000000000000042")}, 401, "", true},
		// A programmatic token takes its own path, which answers 400 on a server with no identity of its own.
		"session token":         {map[string]string{authorization: "Bearer kbc_at_secret"}, 400, "", false},
		"personal access token": {map[string]string{storage: "Bearer kbc_pat_secret"}, 400, "", false},
	}
	// A header may come on more than one line. These cases send a second line, which holds the workload token.
	secondLines := map[string]map[string]string{
		"storage header, second line":       {storage: workload},
		"authorization, second line":        {authorization: "Bearer " + workload},
		"authorization under an empty line": {authorization: "Bearer " + workload},
	}
	cases["storage header, second line"] = workloadCase{map[string]string{storage: "123-456-abc"}, 403, refusedCode, false}
	cases["authorization, second line"] = workloadCase{map[string]string{authorization: "Basic abc"}, 403, refusedCode, false}
	cases["authorization under an empty line"] = workloadCase{
		map[string]string{storage: "", authorization: "Basic abc"}, 403, refusedCode, false,
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			apiScp, mock := streamDeps.NewMockedAPIScope(t, t.Context())
			var verifications atomic.Int32
			var sent atomic.Value
			sent.Store("")
			mock.MockedHTTPTransport().RegisterResponder(
				http.MethodGet, "https://connection.keboola.local/v2/storage/tokens/verify",
				func(r *http.Request) (*http.Response, error) {
					verifications.Add(1)
					sent.Store(r.Header.Get("X-StorageApi-Token"))
					assert.NotContains(t, fmt.Sprint(r.Header), workload, "no header of the call holds the workload token")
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
			for header, value := range secondLines[name] {
				req.Header.Add(header, value)
			}
			req.Header.Set(middleware.ProjectIDHeader, "123")
			resp, err := ts.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			assert.NotContains(t, string(body), workload)
			if name == "next to a storage token" {
				assert.Equal(t, "123-456-abc", sent.Load(), "the storage token is what is sent")
			}
			assert.Equal(t, tc.passed, verifications.Load() > 0)
			// The mocked Storage API refuses every credential which reaches it, hence 401 where one passes.
			assert.Equal(t, tc.status, resp.StatusCode, string(body))
			assert.Contains(t, string(body), tc.body)
			if tc.body != refusedCode {
				assert.NotContains(t, string(body), refusedCode)
			}
		})
	}
}

// A public route reads no credential, so it answers a request with a workload token as any other, and the token is not
// sent to the Storage API.
func TestStreamServer_WorkloadTokensOnPublicRoutes(t *testing.T) {
	t.Parallel()

	workload := serviceAccountJWT()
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
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1", nil)
	require.NoError(t, err)
	req.Header.Add("Authorization", "Bearer 123-456-abc")
	req.Header.Add("Authorization", "Bearer "+workload)
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	// A workload token on a second line drops the whole header, the first line with it.
	req, err = http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1", nil)
	require.NoError(t, err)
	req.Header.Add(StorageTokenHeader, "123-456-abc")
	req.Header.Add(StorageTokenHeader, workload)
	resp, err = ts.Client().Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Zero(t, verifications.Load(), "nothing of a workload token is sent")
}

// padded adds base64 padding to the claims of a JWT, to two characters where none is missing.
func padded(jwt string) string {
	parts := strings.Split(jwt, ".")
	parts[1] += strings.Repeat("=", 4-len(parts[1])%4)
	return strings.Join(parts, ".")
}

// The line of a refused request names its method, path and client, and nothing of its credential or query.
func TestStreamServer_WorkloadRefusalIsLogged(t *testing.T) {
	t.Parallel()

	workload := serviceAccountJWT()
	apiScp, mock := streamDeps.NewMockedAPIScope(t, t.Context())
	ts := httptest.NewServer(NewServer(t.Context(), apiScp, mock.TestConfig()).Handler)
	t.Cleanup(ts.Close)

	refuse := func(path, agent string) string {
		mock.DebugLogger().Truncate()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPatch, ts.URL+path, nil)
		require.NoError(t, err)
		req.Header.Set(StorageTokenHeader, workload)
		req.Header.Set("User-Agent", agent)
		resp, err := ts.Client().Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusForbidden, resp.StatusCode)
		logs := mock.DebugLogger().AllMessages()
		assert.NotContains(t, logs, workload)
		return logs
	}

	logs := refuse("/v1/branches/default/sources/my-source?query=q-value", "client/1.0 "+strings.Repeat("a", 500))
	assert.Contains(t, logs, `"http.method":"PATCH"`)
	assert.Contains(t, logs, `"http.path":"/v1/branches/default/sources/my-source"`)
	assert.Contains(t, logs, `"http.client.agent":"client/1.0 aaa`)
	assert.NotContains(t, logs, "q-value")
	assert.NotContains(t, logs, strings.Repeat("a", loggedAgentLength), "the user agent is cut")

	// The path of the address of a source holds its secret.
	logs = refuse("/stream/123/my-source/source-secret-value", "client/1.0")
	assert.Contains(t, logs, `"http.path":"(not an API path)"`)
	assert.NotContains(t, logs, "source-secret-value")

	logs = refuse("/v1/"+strings.Repeat("b", 500), "client/1.0")
	assert.NotContains(t, logs, strings.Repeat("b", loggedPathLength), "the path is cut")
}

// What follows the guard sees no Authorization header which holds a workload token: the test of a source returns the
// headers of its request.
func TestRefuseWorkloadTokens_AuthorizationBesideAStorageTokenIsRemoved(t *testing.T) {
	t.Parallel()

	for authorization, want := range map[string]string{
		"Bearer " + serviceAccountJWT(): "",
		"Bearer 123-456-other":          "Bearer 123-456-other",
	} {
		var seen http.Header
		next := http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) { seen = req.Header })
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/branches/default/sources/s/test", nil)
		req.Header.Set(StorageTokenHeader, "123-456-abc")
		req.Header.Set(authorizationHeader, authorization)

		refuseWorkloadTokens(log.NewDebugLogger())(next).ServeHTTP(httptest.NewRecorder(), req)

		require.NotNil(t, seen)
		assert.Equal(t, want, seen.Get(authorizationHeader))
		assert.Equal(t, "123-456-abc", seen.Get(StorageTokenHeader))
	}
}
