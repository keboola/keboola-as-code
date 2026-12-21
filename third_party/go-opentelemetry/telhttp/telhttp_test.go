package telhttp_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/keboola/go-opentelemetry/telhttp"
	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	traceID     = "0af7651916cd43dd8448eb211c80319c"
	parentID    = "b7ad6b7169203331"
)

func attr(span sdktrace.ReadOnlySpan, key string) (string, bool) {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.String(), true
		}
	}
	return "", false
}

func serve(t *testing.T, handler http.Handler, method, target string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, target, nil)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func ok() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_ServerSpanContinuesTheIncomingTrace(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)

	serve(t, telhttp.Handler(ok()), http.MethodGet, "/items", "traceparent", traceparent)

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.Equal(t, trace.SpanKindServer, span.SpanKind())
	assert.Equal(t, traceID, span.SpanContext().TraceID().String())
	assert.Equal(t, parentID, span.Parent().SpanID().String())
	status, found := attr(span, "http.response.status_code")
	require.True(t, found)
	assert.Equal(t, "200", status)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_ServerSpanContinuesAnIncomingB3Trace(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)

	serve(t, telhttp.Handler(ok()), http.MethodGet, "/items", "X-B3-TraceId", traceID, "X-B3-SpanId", parentID, "X-B3-Sampled", "1")

	require.Len(t, recorder.Spans(), 1)
	assert.Equal(t, traceID, recorder.Spans()[0].SpanContext().TraceID().String())
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_SpanNameAndRouteComeFromTheMuxPattern(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	mux := http.NewServeMux()
	mux.Handle("GET /items/{id}", ok())

	serve(t, telhttp.Handler(mux), http.MethodGet, "/items/42")

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.Equal(t, "GET /items/{id}", span.Name())
	route, found := attr(span, "http.route")
	require.True(t, found)
	assert.Equal(t, "/items/{id}", route)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_ExcludedPathsMakeNoSpan(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	handler := telhttp.Handler(ok(), telhttp.WithExcludedPaths("/health-check", "/metrics"))

	assert.Equal(t, http.StatusOK, serve(t, handler, http.MethodGet, "/health-check").Code)
	serve(t, handler, http.MethodGet, "/metrics")
	assert.Empty(t, recorder.Spans())

	serve(t, handler, http.MethodGet, "/health-check/deep")
	serve(t, handler, http.MethodGet, "/items")
	assert.Len(t, recorder.Spans(), 2)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_PublicEndpointLinksTheIncomingTrace(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)

	serve(t, telhttp.Handler(ok(), telhttp.WithPublicEndpoint()), http.MethodGet, "/items", "traceparent", traceparent)

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.False(t, span.Parent().IsValid())
	assert.NotEqual(t, traceID, span.SpanContext().TraceID().String())
	require.Len(t, span.Links(), 1)
	assert.Equal(t, traceID, span.Links()[0].SpanContext.TraceID().String())
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_PanicSetsErrorAndPanicsAgain(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	handler := telhttp.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))

	assert.PanicsWithValue(t, "boom", func() { serve(t, handler, http.MethodGet, "/items") })

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.Equal(t, codes.Error, span.Status().Code)
	assert.Equal(t, "panic", span.Status().Description)
	require.Len(t, span.Events(), 1)
	assert.Equal(t, "exception", span.Events()[0].Name)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_AbortedHandlerIsNotAnError(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	handler := telhttp.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))

	assert.PanicsWithValue(t, http.ErrAbortHandler, func() { serve(t, handler, http.MethodGet, "/items") })

	require.Len(t, recorder.Spans(), 1)
	assert.Equal(t, codes.Unset, recorder.Spans()[0].Status().Code)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_MakesNoHTTPMetrics(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)

	serve(t, telhttp.Handler(ok()), http.MethodGet, "/items")

	for _, metric := range recorder.Metrics() {
		assert.False(t, strings.HasPrefix(metric.Name, "http."), metric.Name)
	}
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestSetRoute_RenamesTheServerSpan(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		telhttp.SetRoute(r.Context(), "/projects/{id}")
		w.WriteHeader(http.StatusOK)
	})

	serve(t, telhttp.Handler(router), http.MethodPost, "/projects/7")

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.Equal(t, "POST /projects/{id}", span.Name())
	route, found := attr(span, "http.route")
	require.True(t, found)
	assert.Equal(t, "/projects/{id}", route)
}

// A middleware between Handler and the router may start a span and pass its context down. SetRoute still names the
// SERVER span, and leaves the span of the middleware as it is.
//
//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestSetRoute_NamesTheServerSpanBehindAMiddlewareWithItsOwnSpan(t *testing.T) {
	tp, recorder := teltest.NewRecorder(t)
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		telhttp.SetRoute(r.Context(), "/items/{id}")
		w.WriteHeader(http.StatusOK)
	})
	auth := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := tp.TracerProvider().Tracer("test").Start(r.Context(), "auth")
		defer span.End()
		router.ServeHTTP(w, r.WithContext(ctx))
	})

	serve(t, telhttp.Handler(auth), http.MethodGet, "/items/7")

	require.Len(t, recorder.Spans(), 2)
	for _, span := range recorder.Spans() {
		_, hasRoute := attr(span, "http.route")
		switch span.SpanKind() {
		case trace.SpanKindServer:
			assert.Equal(t, "GET /items/{id}", span.Name())
			assert.True(t, hasRoute, "the SERVER span has http.route")
		default:
			assert.Equal(t, "auth", span.Name())
			assert.False(t, hasRoute, "the span of the middleware has no http.route")
		}
	}
}

// A catch-all pattern of the mux in front of another router must not hide the route that the router sets.
//
//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestSetRoute_WinsOverTheCatchAllPatternOfTheMux(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		telhttp.SetRoute(r.Context(), "/projects/{id}")
		w.WriteHeader(http.StatusOK)
	})
	mux := http.NewServeMux()
	mux.Handle("/", router)

	serve(t, telhttp.Handler(mux), http.MethodPost, "/projects/7")

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.Equal(t, "POST /projects/{id}", span.Name())
	route, found := attr(span, "http.route")
	require.True(t, found)
	assert.Equal(t, "/projects/{id}", route)
}

// A service that mounts the handler under an outer mux, with a catch-all pattern, must still get the route of SetRoute.
//
//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestSetRoute_WinsOverThePatternOfAnOuterMux(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		telhttp.SetRoute(r.Context(), "/projects/{id}")
		w.WriteHeader(http.StatusOK)
	})
	outer := http.NewServeMux()
	outer.Handle("/", telhttp.Handler(router))

	serve(t, outer, http.MethodPost, "/projects/7")

	require.Len(t, recorder.Spans(), 1)
	span := recorder.Spans()[0]
	assert.Equal(t, "POST /projects/{id}", span.Name())
	route, found := attr(span, "http.route")
	require.True(t, found)
	assert.Equal(t, "/projects/{id}", route)
}

// Without SetRoute, the pattern of the outer mux names the span.
//
//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_RouteOfTheOuterMuxIsTheFallback(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	outer := http.NewServeMux()
	outer.Handle("GET /items/{id}", telhttp.Handler(ok()))

	serve(t, outer, http.MethodGet, "/items/42")

	require.Len(t, recorder.Spans(), 1)
	assert.Equal(t, "GET /items/{id}", recorder.Spans()[0].Name())
}

// Handler must not change what the application sees: under an outer mux, r.Pattern is the pattern of that mux.
//
//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_ApplicationSeesThePatternOfTheOuterMux(t *testing.T) {
	teltest.NewRecorder(t)
	var seen string
	app := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Pattern
		w.WriteHeader(http.StatusOK)
	})
	outer := http.NewServeMux()
	outer.Handle("GET /items/{id}", telhttp.Handler(app))

	serve(t, outer, http.MethodGet, "/items/42")

	assert.Equal(t, "GET /items/{id}", seen)
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestHandler_RouteOfAPatternWithAHostAndAMethod(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)
	mux := http.NewServeMux()
	mux.Handle("GET example.com/items/{id}", ok())

	serve(t, telhttp.Handler(mux), http.MethodGet, "http://example.com/items/42")

	require.Len(t, recorder.Spans(), 1)
	assert.Equal(t, "GET /items/{id}", recorder.Spans()[0].Name())
}

//nolint:paralleltest // NewRecorder sets the global tracer provider and propagator.
func TestSetRoute_WithoutASpanDoesNothing(t *testing.T) {
	teltest.NewRecorder(t)

	assert.NotPanics(t, func() { telhttp.SetRoute(t.Context(), "/projects/{id}") })
}
