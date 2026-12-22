// Package telhttp instruments HTTP servers and clients with the providers and the propagator that telemetry.Init sets.
package telhttp

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Option changes how Handler instruments requests.
type Option func(*config)

type config struct {
	excludedPaths []string
	public        bool
}

// WithExcludedPaths makes no span for the requests to these exact paths, for example the health check.
func WithExcludedPaths(paths ...string) Option {
	return func(c *config) { c.excludedPaths = append(c.excludedPaths, paths...) }
}

// WithPublicEndpoint makes the span of every request a new root that links the incoming trace, instead of continuing
// it. Use it where a caller outside the platform must not choose the trace.
func WithPublicEndpoint() Option {
	return func(c *config) { c.public = true }
}

// Handler makes a SERVER span for every request and continues the trace of its headers. The span is named after the
// method and the route of the http.ServeMux pattern that matched. The mux must be the handler itself or a handler that
// Handler wraps directly: a middleware that copies the request in between hides the pattern. For other routers, and
// behind such a middleware, call SetRoute after the routing. A panic of the handler sets the status of the span to
// ERROR, and then panics again.
//
// Call Handler after telemetry.Init. The handler makes no HTTP metrics, because the platform collector takes only the
// Go runtime metrics.
func Handler(h http.Handler, opts ...Option) http.Handler {
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}

	otelOpts := []otelhttp.Option{
		otelhttp.WithMeterProvider(metricnoop.NewMeterProvider()),
	}
	if len(cfg.excludedPaths) > 0 {
		otelOpts = append(otelOpts, otelhttp.WithFilter(func(r *http.Request) bool {
			return !slices.Contains(cfg.excludedPaths, r.URL.Path)
		}))
	}
	if cfg.public {
		otelOpts = append(otelOpts, otelhttp.WithPublicEndpointFn(func(*http.Request) bool { return true }))
	}

	h = markPanic(trackRoute(h))
	if cfg.public {
		h = dropRemoteContext(h)
	}
	instrumented := otelhttp.NewHandler(h, "server", otelOpts...)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := &routeState{outerPattern: r.Pattern}
		r = r.WithContext(context.WithValue(r.Context(), routeKey{}, state))
		r.Pattern = ""
		instrumented.ServeHTTP(w, r)
	})
}

// dropRemoteContext clears the ids of the caller that are still in the context. That happens only when no span is made,
// as with a disabled SDK.
func dropRemoteContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if trace.SpanContextFromContext(r.Context()).IsRemote() {
			r = r.WithContext(trace.ContextWithSpanContext(r.Context(), trace.SpanContext{}))
		}
		next.ServeHTTP(w, r)
	})
}

// markPanic sets the status of the SERVER span to ERROR when the handler panics. The SDK records the exception event
// when the span ends.
func markPanic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if recovered != http.ErrAbortHandler { //nolint:errorlint // the handler aborts with this exact value
				trace.SpanFromContext(r.Context()).SetStatus(codes.Error, "panic")
			}
			panic(recovered)
		}()
		next.ServeHTTP(w, r)
	})
}

type routeKey struct{}

// routeState holds what the span needs to know about the route of a request: whether SetRoute was called, the
// pattern of a mux in front of Handler, and the SERVER span.
type routeState struct {
	set          atomic.Bool
	outerPattern string
	server       trace.Span
}

// trackRoute names the SERVER span after the pattern of the http.ServeMux that matched, unless the handler called
// SetRoute. The pattern of a mux in front of Handler is the fallback. A catch-all pattern such as "/" must not hide the
// route that a router sets, so Handler hides the outer pattern from otelhttp. The handler still sees it in
// r.Pattern, until a mux inside Handler sets its own.
func trackRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state, _ := r.Context().Value(routeKey{}).(*routeState)
		r = r.WithContext(r.Context())
		if state != nil {
			r.Pattern = state.outerPattern
			state.server = trace.SpanFromContext(r.Context())
		}
		defer func() {
			if state == nil || state.set.Load() {
				return
			}
			route := routeOfPattern(r.Pattern)
			if route == "" {
				route = routeOfPattern(state.outerPattern)
			}
			if route != "" {
				SetRoute(r.Context(), route)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// routeOfPattern returns the path of a mux pattern, without its method and host: "GET example.com/items/{id}" gives
// "/items/{id}".
func routeOfPattern(pattern string) string {
	if _, afterMethod, found := strings.Cut(pattern, " "); found {
		pattern = afterMethod
	}
	if i := strings.Index(pattern, "/"); i > 0 {
		pattern = pattern[i:]
	}

	return pattern
}

// SetRoute names the SERVER span of the request after its method and the route, for example "GET /items/{id}", and
// sets http.route. Call it from a router that knows the route only after the routing. A middleware that started a span
// of its own does not change which span is named. It does nothing when the span is not recording.
func SetRoute(ctx context.Context, route string) {
	span := trace.SpanFromContext(ctx)
	if state, ok := ctx.Value(routeKey{}).(*routeState); ok {
		state.set.Store(true)
		if state.server != nil {
			span = state.server
		}
	}
	if !span.IsRecording() {
		return
	}

	span.SetAttributes(attribute.String("http.route", route))
	if readable, ok := span.(sdktrace.ReadOnlySpan); ok {
		if method, _, _ := strings.Cut(readable.Name(), " "); method != "" {
			span.SetName(method + " " + route)
		}
	}
}

// Transport makes a CLIENT span for every request and sends the trace headers of the global propagator. A request
// without a parent span makes no span and sends no trace headers. Trace headers that the request already has, such as
// those of a forwarded request, do not leave: traceparent, tracestate, b3 and x-b3-*. With OTEL_PROPAGATORS=none the
// headers of the request stay as they are. The transport makes no HTTP metrics. A nil base means
// http.DefaultTransport.
//
// It has the type of client-go rest.Config.WrapTransport. Use it for a client that has no tracing of its own.
func Transport(base http.RoundTripper) http.RoundTripper {
	return dropTraceHeaders{otelhttp.NewTransport(base, otelhttp.WithMeterProvider(metricnoop.NewMeterProvider()))}
}

type dropTraceHeaders struct{ next http.RoundTripper }

func (t dropTraceHeaders) RoundTrip(r *http.Request) (*http.Response, error) {
	if len(otel.GetTextMapPropagator().Fields()) > 0 {
		r = r.Clone(r.Context())
		maps.DeleteFunc(r.Header, func(name string, _ []string) bool { return isTraceHeader(name) })
	}

	return t.next.RoundTrip(r)
}

func isTraceHeader(name string) bool {
	switch name = strings.ToLower(name); name {
	case "traceparent", "tracestate", "b3":
		return true
	default:
		return strings.HasPrefix(name, "x-b3-")
	}
}
