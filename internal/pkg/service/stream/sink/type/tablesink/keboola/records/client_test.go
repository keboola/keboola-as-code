package records_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
)

type call struct {
	method, path, identity, subject, body string
}

func newClient(t *testing.T, status int, answer string) (*records.Client, *call) {
	t.Helper()

	got := &call{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		*got = call{
			method: r.Method, path: r.URL.RequestURI(), body: string(body),
			identity: r.Header.Get("X-Kubernetes-Authorization"), subject: r.Header.Get("X-Subject-Token"),
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(server.Close)

	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("pod-token"), 0o600))
	client, err := records.NewClient(server.URL+"/", tokenPath, 10*time.Second)
	require.NoError(t, err)
	return client, got
}

// The wire format of Connection: the proof of the person goes in one place only, and only where a person acts.
func TestClient_Requests(t *testing.T) {
	t.Parallel()

	client, got := newClient(t, http.StatusCreated, `{"id":7,"projectId":1,"configurationId":"web/clicks","origin":"stream-sink"}`)
	request := records.CreateRequest{ProjectID: 1, BranchID: 2, SourceID: "web", SinkID: "clicks", TableID: "in.c-web.clicks", HolderKey: "k"}
	record, err := client.Create(t.Context(), request, records.Proof{Bearer: "kbc_pat_x"})
	require.NoError(t, err)
	assert.Equal(t, 7, record.ID)
	assert.Equal(t, call{
		method: http.MethodPost, path: "/manage/internal/auth-bridge/stream-sinks/records",
		identity: "Bearer pod-token", subject: "Bearer kbc_pat_x",
		body: `{"projectId":1,"branchId":2,"sourceId":"web","sinkId":"clicks","tableId":"in.c-web.clicks","holderKey":"k"}`,
	}, *got)

	client, got = newClient(t, http.StatusNoContent, "")
	require.NoError(t, client.Check(t.Context(), 1, 2, []string{"in.c-web.clicks"}, records.Proof{StorageToken: "1-abc"}))
	assert.Empty(t, got.subject)
	assert.JSONEq(t, `{"projectId":1,"branchId":2,"tableIds":["in.c-web.clicks"],"storageToken":"1-abc"}`, got.body)

	client, got = newClient(t, http.StatusOK, `{"mode":"token","tokenId":"5","token":"1-secret","expires":"2027-01-02T10:00:00+00:00"}`)
	token, err := client.Mint(t.Context(), 1, 7)
	require.NoError(t, err)
	assert.Equal(t, "1-secret", token.Token)
	assert.False(t, token.Expires.IsZero())
	assert.Empty(t, got.subject)
	assert.JSONEq(t, `{"projectId":1,"authorityRecordId":7}`, got.body)
}

func TestClient_Refusals(t *testing.T) {
	t.Parallel()

	client, _ := newClient(t, http.StatusForbidden, `{"code":"manage.authBridge.mintRefused","error":"refused"}`)
	_, err := client.Mint(t.Context(), 1, 7)
	assert.True(t, records.IsRefused(err))
	assert.ErrorContains(t, err, "manage.authBridge.mintRefused")

	client, _ = newClient(t, http.StatusServiceUnavailable, "")
	_, err = client.Mint(t.Context(), 1, 7)
	require.Error(t, err)
	assert.False(t, records.IsRefused(err))

	// A redirect is not followed, so the credentials reach no other address.
	client, _ = newClient(t, http.StatusTemporaryRedirect, "")
	require.Error(t, client.Revoke(t.Context(), 7))
}
