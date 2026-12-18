package middleware

import (
	"context"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
)

const (
	SpanName           = "http.server.request"
	RequestSpanCtxKey  = ctxKey("request-span")
	attrRequestID      = "http.request_id"
	attrURLQuery       = "url.query"
	attrRequestHeader  = "http.header."
	attrResponseHeader = "http.response.header."
	// Extra attributes for DataDog.
	attrSpanKind            = "span.kind"
	attrSpanKindValueServer = "server"
	attrSpanType            = "span.type"
	attrSpanTypeValueServer = "web"
)

// OpenTelemetry creates the server span of the request, and adds the request and response attributes to it.
func OpenTelemetry(tp trace.TracerProvider, mp metric.MeterProvider, cfg Config) Middleware {
	attributes := OpenTelemetryAttributes(cfg)
	return func(next http.Handler) http.Handler {
		return otelhttp.NewHandler(attributes(next), SpanName, otelOptions(cfg, tp, mp)...)
	}
}

// OpenTelemetryAttributes adds the request and response attributes to the server span that is already in the context,
// and makes it available via RequestSpan. The span is created by an outer handler.
func OpenTelemetryAttributes(cfg Config) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if isTelemetryDisabled(req) {
				next.ServeHTTP(w, req)
				return
			}

			ctx := req.Context()
			span := trace.SpanFromContext(ctx)

			// Set additional request attributes
			span.SetAttributes(spanRequestAttrs(&cfg, req)...)
			ctx = context.WithValue(ctx, RequestCtxKey, req)
			ctx = context.WithValue(ctx, RequestSpanCtxKey, span)

			// Route and route params must be obtained by the OpenTelemetryRoute middleware registered to httptreemux.Muxer.
			// At this point, we set the list of redacted parameters to the context.
			ctx = context.WithValue(ctx, redactedRouteParamsCtxKey, cfg.redactedRouteParams)

			// Process request
			next.ServeHTTP(w, req.WithContext(ctx))

			// Set addition response attributes
			span.SetAttributes(spanResponseAttrs(&cfg, w.Header())...)
		})
	}
}

func RequestSpan(ctx context.Context) (trace.Span, bool) {
	v, ok := ctx.Value(RequestSpanCtxKey).(trace.Span)
	return v, ok
}

func otelOptions(cfg Config, tp trace.TracerProvider, _ metric.MeterProvider) []otelhttp.Option {
	out := []otelhttp.Option{
		otelhttp.WithTracerProvider(tp),
		// Use noop MeterProvider to disable HTTP server metrics (they duplicate Datadog APM functionality)
		otelhttp.WithMeterProvider(noop.NewMeterProvider()),
		otelhttp.WithFilter(func(req *http.Request) bool {
			return !isTelemetryDisabled(req)
		}),
		// otelhttp names server spans after the HTTP method by default; keep SpanName.
		otelhttp.WithSpanNameFormatter(func(operation string, _ *http.Request) string {
			return operation
		}),
	}
	if cfg.propagators != nil {
		out = append(out, otelhttp.WithPropagators(cfg.propagators))
	}
	return out
}

func spanRequestAttrs(cfg *Config, req *http.Request) (out []attribute.KeyValue) {
	// Request ID
	requestID, _ := req.Context().Value(RequestIDCtxKey).(string)
	out = append(out, attribute.String(attrRequestID, requestID))

	// Mark the span as HTTP server request
	out = append(
		out,
		attribute.String(attrSpanKind, attrSpanKindValueServer),
		attribute.String(attrSpanType, attrSpanTypeValueServer),
	)

	// Query, secret values are masked
	if req.URL.RawQuery != "" {
		out = append(out, attribute.String(attrURLQuery, redactQueryPairs(req.URL.RawQuery, cfg)))
	}

	// Headers
	{
		attrs := make([]attribute.KeyValue, 0, len(req.Header))
		for key, values := range req.Header {
			key = strings.ToLower(key)
			if key == "user-agent" {
				// Skip, it is already present from otelhttp
				continue
			}
			if !headerAllowed(cfg, key) {
				continue
			}
			attrs = append(attrs, attribute.String(attrRequestHeader+key, headerValue(cfg, key, values)))
		}
		sort.SliceStable(attrs, func(i, j int) bool {
			return attrs[i].Key < attrs[j].Key
		})
		out = append(out, attrs...)
	}

	return out
}

func spanResponseAttrs(cfg *Config, header http.Header) (out []attribute.KeyValue) {
	// Headers
	{
		attrs := make([]attribute.KeyValue, 0, len(header))
		for key, values := range header {
			key = strings.ToLower(key)
			if !headerAllowed(cfg, key) {
				continue
			}
			attrs = append(attrs, attribute.String(attrResponseHeader+key, headerValue(cfg, key, values)))
		}
		sort.SliceStable(attrs, func(i, j int) bool {
			return attrs[i].Key < attrs[j].Key
		})
		out = append(out, attrs...)
	}
	return out
}

// headerAllowed returns true if the header can be recorded in the span, see WithAllowedHeaders.
func headerAllowed(cfg *Config, key string) bool {
	if cfg.allowedHeaders == nil {
		return true
	}
	_, found := cfg.allowedHeaders[key]
	return found
}

func headerValue(cfg *Config, key string, values []string) string {
	if _, found := cfg.redactedHeaders[key]; found {
		return maskedValue
	}
	if (key == "location" || key == "referer") && len(cfg.redactedQueryParams) > 0 {
		redacted := make([]string, len(values))
		for i, value := range values {
			redacted[i] = redactURLQuery(value, cfg)
		}
		values = redacted
	}
	return strings.Join(values, ";")
}

// redactURLQuery masks the values of the redacted query parameters in a URL.
func redactURLQuery(rawURL string, cfg *Config) string {
	base, rest, hasQuery := strings.Cut(rawURL, "?")
	if !hasQuery {
		return rawURL
	}
	query, fragment, hasFragment := strings.Cut(rest, "#")
	out := base + "?" + redactQueryPairs(query, cfg)
	if hasFragment {
		out += "#" + fragment
	}
	return out
}

// redactQueryPairs masks the values of the redacted parameters in a raw query string.
func redactQueryPairs(rawQuery string, cfg *Config) string {
	pairs := strings.Split(rawQuery, "&")
	for i, pair := range pairs {
		rawKey, _, hasValue := strings.Cut(pair, "=")
		if !hasValue {
			continue
		}
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			key = rawKey
		}
		if _, found := cfg.redactedQueryParams[strings.ToLower(key)]; found {
			pairs[i] = rawKey + "=" + maskedValue
		}
	}
	return strings.Join(pairs, "&")
}
