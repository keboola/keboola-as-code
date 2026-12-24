package dependencies

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"
	"github.com/stretchr/testify/assert"
)

func TestAuthzSubject_ClientIP(t *testing.T) {
	t.Parallel()

	trusted := []string{"10.0.0.0/8"}
	cases := []struct {
		name, peer, forwarded, want string
		proxies                     []string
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
	}

	for _, tc := range cases {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.RemoteAddr = tc.peer
		if tc.forwarded != "" {
			req.Header.Set("X-Forwarded-For", tc.forwarded)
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
