package httpclient

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/request"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

func TestNew_InjectsW3CAndB3Headers(t *testing.T) {
	t.Parallel()

	tel, err := telemetry.New(
		func() (trace.TracerProvider, error) {
			return sdktrace.NewTracerProvider(), nil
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

	assert.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`, got.Get("Traceparent"))
	assert.NotEmpty(t, got.Get("X-B3-Traceid"))
	assert.NotEmpty(t, got.Get("X-B3-Spanid"))
}

func TestNew_ParentlessRequestWithoutSpanInjectsNothing(t *testing.T) {
	t.Parallel()

	tel, err := telemetry.New(
		func() (trace.TracerProvider, error) {
			return noop.NewTracerProvider(), nil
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

	assert.Empty(t, got.Get("Traceparent"))
	assert.Empty(t, got.Get("X-B3-Sampled"))
	assert.Empty(t, got.Get("X-B3-Traceid"))
}
