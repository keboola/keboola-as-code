package telhttp_test

import (
	"context"
	"net/http"
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/keboola/go-opentelemetry/telhttp"
	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// forwardedHeaders are the trace headers of another caller, as a reverse proxy gets them, one header of a vendor that
// the package does not know, and one that has nothing to do with traces.
func forwardedHeaders() map[string]string {
	return map[string]string{
		"Traceparent":        traceparent,
		"Tracestate":         "ext=1",
		"B3":                 traceID + "-" + parentID + "-1",
		"X-B3-Traceid":       traceID,
		"X-B3-Spanid":        parentID,
		"X-B3-Parentspanid":  parentID,
		"X-B3-Sampled":       "1",
		"X-B3-Flags":         "1",
		"X-Datadog-Trace-Id": "42",
		"X-Request-Id":       "req-1",
	}
}

var traceHeaderNames = []string{
	"Traceparent", "Tracestate", "B3", "X-B3-Traceid", "X-B3-Spanid", "X-B3-Parentspanid", "X-B3-Sampled", "X-B3-Flags",
}

// send makes a request with the given headers through telhttp.Transport and returns it.
func send(ctx context.Context, t *testing.T, url string, headers map[string]string) *http.Request {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	require.NoError(t, err)
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	resp, err := (&http.Client{Transport: telhttp.Transport(nil)}).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	return req
}

// initFromEnv runs telemetry.Init, which reads the variables that teltest.NewRecorder clears.
func initFromEnv(t *testing.T, env map[string]string) {
	t.Helper()

	for _, name := range []string{"OTEL_SDK_DISABLED", "OTEL_PROPAGATORS"} {
		t.Setenv(name, env[name])
	}
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	tracerProvider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, tel.Shutdown(context.WithoutCancel(t.Context())))
		otel.SetTracerProvider(tracerProvider)
		otel.SetTextMapPropagator(propagator)
	})
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestTransport_ReplacesTheTraceHeadersOfAForwardedRequest(t *testing.T) {
	tel, _ := teltest.NewRecorder(t)
	server := newEchoServer(t)
	ctx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	defer parent.End()

	req := send(ctx, t, server.URL, forwardedHeaders())

	got := server.lastHeaders()
	ownTrace := parent.SpanContext().TraceID().String()
	assert.Contains(t, got.Get("Traceparent"), ownTrace)
	assert.Equal(t, ownTrace, got.Get("X-B3-Traceid"))
	for _, name := range []string{"Tracestate", "B3", "X-B3-Parentspanid", "X-B3-Flags"} {
		assert.Empty(t, got.Get(name), name)
	}
	assert.Equal(t, "42", got.Get("X-Datadog-Trace-Id"))
	assert.Equal(t, "req-1", got.Get("X-Request-Id"))
	for name, value := range forwardedHeaders() {
		assert.Equal(t, value, req.Header.Get(name), "the request of the caller keeps %s", name)
	}
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestTransport_RemovesForwardedTraceHeadersWithoutAParent(t *testing.T) {
	_, _ = teltest.NewRecorder(t)
	server := newEchoServer(t)

	send(t.Context(), t, server.URL, forwardedHeaders())

	for _, name := range traceHeaderNames {
		assert.Empty(t, server.lastHeaders().Get(name), name)
	}
	assert.Equal(t, "req-1", server.lastHeaders().Get("X-Request-Id"))
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestTransport_WithoutAPropagatorKeepsForwardedHeaders(t *testing.T) {
	initFromEnv(t, map[string]string{"OTEL_PROPAGATORS": "none"})
	server := newEchoServer(t)

	send(t.Context(), t, server.URL, forwardedHeaders())

	for name, value := range forwardedHeaders() {
		assert.Equal(t, value, server.lastHeaders().Get(name), name)
	}
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestHandler_WithDisabledSDK(t *testing.T) {
	tests := []struct {
		name    string
		options []telhttp.Option
		callers bool
	}{
		{name: "a public endpoint drops the ids of the caller", options: []telhttp.Option{telhttp.WithPublicEndpoint()}},
		{name: "another endpoint continues the ids of the caller", callers: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initFromEnv(t, map[string]string{"OTEL_SDK_DISABLED": "true"})
			server := newEchoServer(t)
			var seen trace.SpanContext
			handler := telhttp.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				seen = trace.SpanContextFromContext(r.Context())
				send(r.Context(), t, server.URL, nil)
			}), tt.options...)

			serve(t, handler, http.MethodGet, "/items", "traceparent", traceparent)

			if !tt.callers {
				assert.False(t, seen.IsValid())
				assert.Empty(t, server.lastHeaders().Get("Traceparent"))
				assert.Empty(t, server.lastHeaders().Get("X-B3-Traceid"))
				return
			}
			assert.Equal(t, traceID, seen.TraceID().String())
			assert.Contains(t, server.lastHeaders().Get("Traceparent"), traceID)
			assert.Equal(t, traceID, server.lastHeaders().Get("X-B3-Traceid"))
		})
	}
}
