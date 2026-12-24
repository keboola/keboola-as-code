package dependencies

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

func TestAuthzSubject_ClientIP(t *testing.T) {
	t.Parallel()

	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	cases := []struct {
		name, peer, forwarded, want string
		// appended is a second X-Forwarded-For header, as a proxy may add its own instead of extending the first.
		appended string
		proxies  []netip.Prefix
	}{
		{name: "through a proxy", peer: "10.0.0.1:1", forwarded: "203.0.113.7", proxies: trusted, want: "203.0.113.7"},
		{
			name: "written by the client", peer: "10.0.0.1:1", forwarded: "1.1.1.1, 203.0.113.7, 10.0.0.2", proxies: trusted,
			want: "203.0.113.7",
		},
		{name: "direct", peer: "203.0.113.9:1", forwarded: "1.1.1.1", proxies: trusted, want: "203.0.113.9"},
		{name: "a proxy without the header", peer: "10.0.0.1:1", proxies: trusted},
		{name: "a bad entry", peer: "10.0.0.1:1", forwarded: "unknown", proxies: trusted},
		{name: "no trusted proxy", peer: "203.0.113.9:1"},
		{
			name: "a repeated header", peer: "10.0.0.1:1", forwarded: "1.1.1.1", appended: "203.0.113.7", proxies: trusted,
			want: "203.0.113.7",
		},
		{
			name: "a mapped proxy", peer: "[::ffff:10.0.0.1]:1", forwarded: "203.0.113.7", proxies: trusted,
			want: "203.0.113.7",
		},
		{name: "a mapped direct peer", peer: "[::ffff:203.0.113.9]:1", proxies: trusted, want: "203.0.113.9"},
		{
			name: "mapped entries", peer: "10.0.0.1:1", forwarded: "::ffff:203.0.113.7, ::ffff:10.0.0.2", proxies: trusted,
			want: "203.0.113.7",
		},
	}

	for _, tc := range cases {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.RemoteAddr = tc.peer
		if tc.forwarded != "" {
			req.Header.Set("X-Forwarded-For", tc.forwarded)
		}
		if tc.appended != "" {
			req.Header.Add("X-Forwarded-For", tc.appended)
		}
		assert.Equal(t, tc.want, AuthzSubject(req, 1, "1-2-secret", tc.proxies).ClientIP, tc.name)
	}
}

func TestAuthzSubject_AWorkloadIdentityIsNotSent(t *testing.T) {
	t.Parallel()

	jwt := func(sub string) string {
		return "eyJhbGciOiJSUzI1NiJ9." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"`+sub+`"}`)) + ".c2ln"
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)

	for _, prefix := range []string{"", "Bearer "} {
		workload := prefix + jwt("system:serviceaccount:apps:app")
		assert.False(t, isSent(AuthzSubject(req, 1, workload, nil)), prefix)
		assert.True(t, isSent(AuthzSubject(req, 1, prefix+jwt("user-1"), nil)), prefix)
		assert.True(t, isSent(AuthzSubject(req, 1, prefix+"1-2-secret", nil)), prefix)
	}
}

// isSent reports whether the subject holds a credential. A Credential hides its value, equality reads it.
func isSent(subject kbauthz.Subject) bool {
	return !reflect.DeepEqual(subject.Credential, kbauthz.NewCredential(""))
}

// A comparison of a project in Shadow ends by its own timeout and is logged, and none starts after the shutdown of the
// service.
func TestAPIScope_AuthzCheckInShadow(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	hanging := roundTripper(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})

	identity := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(identity, []byte("identity"), 0o600))
	apiScp, mock := NewMockedAPIScopeWithConfig(t, t.Context(), func(c *config.Config) {
		c.API.KubernetesTokenPath = identity
		c.API.AuthzCheck.Enabled = true
		c.API.AuthzCheck.TrustedProxies = []string{"10.0.0.0/8"}
		c.API.AuthzCheck.Timeout = time.Minute
		c.API.AuthzCheck.ShadowTimeout = 100 * time.Millisecond
	}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: hanging}))

	question := kbauthz.Question{
		ProjectFeatures: []string{kbauthz.FeatureShadow},
		Subject: kbauthz.Subject{
			ProjectID: 1, Credential: kbauthz.NewCredential("1-2-secret"), ClientIP: "203.0.113.7",
		},
		Checks: []kbauthz.Check{{Action: kbauthz.ActionStreamSourceManage}},
		Rule:   func(kbauthz.Check) bool { return true },
	}
	_, err := apiScp.AuthzCheck().Decide(t.Context(), question)
	require.NoError(t, err)

	logged := func() bool {
		return strings.Contains(mock.DebugLogger().AllMessages(),
			"authorization check noAnswer: project=1 action=stream:source:manage rule=true")
	}
	assert.Eventually(t, logged, 10*time.Second, 10*time.Millisecond)

	apiScp.Process().Shutdown(t.Context(), errors.New("test"))
	apiScp.Process().WaitForShutdown()
	_, err = apiScp.AuthzCheck().Decide(t.Context(), question)
	require.NoError(t, err)
	require.NoError(t, apiScp.AuthzCheck().Close(t.Context()))
	assert.Equal(t, int32(1), calls.Load())
}

// The check asks the Connection of the configured host, over HTTPS unless the host names its scheme.
func TestNewAuthzCheck_ConnectionURL(t *testing.T) {
	t.Parallel()

	identity := filepath.Join(t.TempDir(), "identity")
	require.NoError(t, os.WriteFile(identity, []byte("identity"), 0o600))

	for host, want := range map[string]string{
		"connection.keboola.local":         "https://connection.keboola.local",
		"https://connection.keboola.local": "https://connection.keboola.local",
		"http://connection.svc.local":      "http://connection.svc.local",
	} {
		var asked atomic.Value
		capture := roundTripper(func(req *http.Request) (*http.Response, error) {
			asked.Store(req.URL.Scheme + "://" + req.URL.Host)
			return nil, errors.New("not answered")
		})
		cfg := config.New()
		cfg.StorageAPIHost = host
		cfg.API.KubernetesTokenPath = identity
		cfg.API.AuthzCheck.Enabled = true

		client, err := newAuthzCheck(cfg, log.NewNopLogger(), &http.Client{Transport: capture})
		require.NoError(t, err, host)
		_, err = client.Decide(t.Context(), kbauthz.Question{
			ProjectFeatures: []string{kbauthz.FeatureCompatible},
			Subject: kbauthz.Subject{
				ProjectID: 1, Credential: kbauthz.NewCredential("1-2-secret"), ClientIP: "203.0.113.7",
			},
			Checks: []kbauthz.Check{{Action: kbauthz.ActionStreamSourceManage}},
			Rule:   func(kbauthz.Check) bool { return true },
		})
		require.Error(t, err, host)
		require.NoError(t, client.Close(t.Context()))
		assert.Equal(t, want, asked.Load(), host)
	}
}

type roundTripper func(req *http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestParseTrustedProxies(t *testing.T) {
	t.Parallel()

	prefixes, err := parseTrustedProxies([]string{"10.0.0.0/8", "2001:db8::/32"})
	require.NoError(t, err)
	assert.Equal(t, []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("2001:db8::/32")}, prefixes)

	_, err = parseTrustedProxies([]string{"10.0.0.0/8", "10.0.0.1"})
	require.ErrorContains(t, err, "invalid trusted proxy network")
}
