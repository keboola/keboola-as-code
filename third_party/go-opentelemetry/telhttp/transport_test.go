package telhttp_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/keboola/go-opentelemetry/telhttp"
	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// echoServer remembers the headers of the last request it got.
type echoServer struct {
	*httptest.Server

	mu      sync.Mutex
	headers http.Header
}

func newEchoServer(t *testing.T) *echoServer {
	t.Helper()

	s := &echoServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.headers = r.Header.Clone()
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(s.Close)

	return s
}

func (s *echoServer) lastHeaders() http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.headers
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestTransport_NoSpanAndNoHeadersWithoutAParent(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	server := newEchoServer(t)
	client := &http.Client{Transport: telhttp.Transport(nil)}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Empty(t, recorder.Spans())
	for name := range server.lastHeaders() {
		assert.False(t, strings.EqualFold(name, "traceparent") || strings.HasPrefix(strings.ToLower(name), "x-b3-"), name)
	}
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestTransport_UnderAParentOneClientSpanAndTheHeaders(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)
	server := newEchoServer(t)
	client := &http.Client{Transport: telhttp.Transport(nil)}
	ctx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/v1/items?token=secret", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	parent.End()

	clients := 0
	for _, span := range recorder.Spans() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}
		clients++
		assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
		assert.Contains(t, server.lastHeaders().Get("Traceparent"), span.SpanContext().SpanID().String())
		assert.Equal(t, span.SpanContext().TraceID().String(), server.lastHeaders().Get("X-B3-Traceid"))
		url, found := attr(span, "url.full")
		require.True(t, found)
		assert.Equal(t, server.URL, url)
	}
	assert.Equal(t, 1, clients)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestTransport_MakesNoHTTPMetrics(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)
	server := newEchoServer(t)
	client := &http.Client{Transport: telhttp.Transport(nil)}
	ctx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	defer parent.End()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	for _, metric := range recorder.Metrics() {
		assert.False(t, strings.HasPrefix(metric.Name, "http."), metric.Name)
	}
}

func TestTransport_FitsAClientGoWrapper(t *testing.T) {
	t.Parallel()

	// rest.Config.WrapTransport of client-go has this type.
	wrapTransport := func(wrap func(http.RoundTripper) http.RoundTripper) http.RoundTripper {
		return wrap(http.DefaultTransport)
	}

	assert.NotNil(t, wrapTransport(telhttp.Transport))
}
