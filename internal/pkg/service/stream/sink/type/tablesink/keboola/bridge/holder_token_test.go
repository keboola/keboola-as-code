package bridge_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
)

type staticAuth struct{}

func (staticAuth) AuthHeaders() (map[string]string, error) {
	return map[string]string{"X-Kubernetes-Authorization": "Bearer sa-token"}, nil
}

func TestHolderTokenRemover_Request(t *testing.T) {
	t.Parallel()

	cases := []struct {
		cause string
		body  string
	}{
		{cause: "", body: `{"projectId":123,"token":"secret"}`},
		{cause: "Bearer kbc_at_x", body: `{"projectId":123,"token":"secret","causeCredential":"Bearer kbc_at_x"}`},
	}

	for _, tc := range cases {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, http.MethodPost, r.Method)
			assert.Equal(t, "/manage/internal/auth-bridge/holder-tokens/delete", r.URL.Path)
			assert.Equal(t, "Bearer sa-token", r.Header.Get("X-Kubernetes-Authorization"))
			assert.JSONEq(t, tc.body, string(body))
			_, _ = w.Write([]byte(`{"status":"deleted"}`))
		}))
		t.Cleanup(server.Close)

		remover := bridge.NewHolderTokenRemover(server.URL, staticAuth{}, time.Second)
		require.NoError(t, remover.RemoveToken(t.Context(), bridge.TokenRemovalRequest{ProjectID: 123, Secret: "secret", CauseCredential: tc.cause}))
	}
}

func TestHolderTokenRemover_Answers(t *testing.T) {
	t.Parallel()

	const (
		removed = "removed"
		missing = "route missing"
		refused = "refused"
		failed  = "failed"
	)

	cases := []struct {
		name   string
		status int
		body   string
		result string
	}{
		{name: "deleted", status: 200, body: `{"status":"deleted"}`, result: removed},
		{name: "gone", status: 200, body: `{"status":"gone"}`, result: removed},
		{name: "200 without a status", status: 200, body: `{}`, result: failed},
		{name: "200 which is not JSON", status: 200, body: `<html>`, result: failed},
		{name: "not proven", status: 409, body: `{"code":"manage.authBridge.holderTokenNotProven"}`, result: refused},
		{name: "another conflict", status: 409, body: `{"code":"other"}`, result: failed},
		{name: "token refused", status: 403, body: `{"code":"manage.authBridge.holderTokenRefused"}`, result: refused},
		{name: "caller refused", status: 403, body: `{"code":"other"}`, result: failed},
		{name: "invalid request", status: 400, body: `{}`, result: failed},
		{name: "service token refused", status: 401, body: `{}`, result: failed},
		{name: "no route", status: 404, body: `<html>`, result: missing},
		{name: "server error", status: 503, body: ``, result: failed},
		{name: "redirect", status: 307, body: ``, result: failed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/elsewhere" {
					t.Error("the secret must not follow a redirect")
					return
				}
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(server.Close)

			remover := bridge.NewHolderTokenRemover(server.URL, staticAuth{}, time.Second)
			err := remover.RemoveToken(t.Context(), bridge.TokenRemovalRequest{ProjectID: 123, Secret: "secret"})

			switch tc.result {
			case removed:
				require.NoError(t, err)
			case missing:
				require.ErrorIs(t, err, bridge.ErrTokenRemovalRouteMissing)
			case refused:
				require.ErrorIs(t, err, bridge.ErrTokenRemovalRefused)
			default:
				require.Error(t, err)
				require.NotErrorIs(t, err, bridge.ErrTokenRemovalRouteMissing)
				require.NotErrorIs(t, err, bridge.ErrTokenRemovalRefused)
				assert.NotContains(t, err.Error(), "secret")
			}
		})
	}
}
