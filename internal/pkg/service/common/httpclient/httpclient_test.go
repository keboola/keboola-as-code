package httpclient

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/request"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

func TestNew_InjectsW3CAndB3Headers(t *testing.T) {
	t.Parallel()

	var got http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	cl := New(WithTelemetry(telemetry.NewForTest(t)), WithoutForcedHTTP2())
	_, _, err := request.NewHTTPRequest(cl).WithGet(server.URL).Send(t.Context())
	require.NoError(t, err)

	assert.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$`, got.Get("Traceparent"))
	assert.NotEmpty(t, got.Get("X-B3-Traceid"))
	assert.NotEmpty(t, got.Get("X-B3-Spanid"))
}
