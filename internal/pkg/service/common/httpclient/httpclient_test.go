package httpclient

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/request"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/servicectx"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry/datadog"
)

func TestNew_InjectsW3CAndB3Headers(t *testing.T) {
	t.Parallel()

	tel, err := telemetry.New(
		func() (trace.TracerProvider, error) {
			return datadog.NewTracerProvider(log.NewDebugLogger(), servicectx.NewForTest(t)), nil
		},
		nil,
	)
	require.NoError(t, err)

	var got http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	cl := New(WithTelemetry(tel), WithoutForcedHTTP2())
	_, _, err = request.NewHTTPRequest(cl).WithGet(server.URL).Send(t.Context())
	require.NoError(t, err)

	assert.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$`, got.Get("Traceparent"))
	assert.Regexp(t, `^dd=s:`, got.Get("Tracestate"))
	assert.NotEmpty(t, got.Get("X-B3-Traceid"))
	assert.NotEmpty(t, got.Get("X-B3-Spanid"))
}
