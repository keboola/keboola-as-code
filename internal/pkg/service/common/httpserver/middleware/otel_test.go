package middleware_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dimfeld/httptreemux/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	otelTrace "go.opentelemetry.io/otel/trace"
	goa "goa.design/goa/v3/pkg"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

const (
	responseContent = "some response"
)

func TestOpenTelemetryMiddleware(t *testing.T) {
	t.Parallel()

	// Setup tracing
	tel := telemetry.NewForTest(t)

	// Create muxer
	mux := httptreemux.NewContextMux()
	mux.UseHandler(middleware.OpenTelemetryExtractRoute())
	cfg := middleware.NewConfig(
		middleware.WithRedactedRouteParam("secret1"),
		middleware.WithRedactedHeader("X-StorageAPI-Token"),
		middleware.WithFilter(func(req *http.Request) bool {
			return req.URL.Path != "/api/ignored-all"
		}),
		middleware.WithFilterTracing(func(req *http.Request) bool {
			return req.URL.Path != "/api/ignored-tracing"
		}),
	)

	// Create group
	grp := mux.NewGroup("/api")

	// Register ignored routes
	grp.GET("/ignored-all", func(w http.ResponseWriter, req *http.Request) {
		_, span := tel.Tracer().Start(req.Context(), "my-ignored-span-1")
		span.End(nil)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(responseContent))
	})
	grp.GET("/ignored-tracing", func(w http.ResponseWriter, req *http.Request) {
		_, span := tel.Tracer().Start(req.Context(), "my-ignored-span-2")
		span.End(nil)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(responseContent))
	})

	// Simulate Goa framework
	grp.UseHandler(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			// Add fake Goa metadata
			ctx := req.Context()
			ctx = context.WithValue(ctx, goa.ServiceKey, "MyService")
			ctx = context.WithValue(ctx, goa.MethodKey, "MyEndpoint")

			// Apply middleware to nop Goa endpoint
			goaEndpoint := func(ctx context.Context, request any) (any, error) { return nil, nil }
			goaEndpoint = middleware.OpenTelemetryExtractEndpoint()(goaEndpoint)

			// Invoke nop endpoint
			_, err := goaEndpoint(ctx, nil)
			require.NoError(t, err)

			next.ServeHTTP(w, req.WithContext(ctx))
		})
	})

	// Register endpoint
	grp.POST("/item/:id/:secret1", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(responseContent))
	})

	// Create request
	rec := httptest.NewRecorder()
	body := io.NopCloser(strings.NewReader("some body"))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/item/123/my-secret-1?foo=bar&secret2=my-secret-2&token=my-token", body)
	req.Header.Set("User-Agent", "my-user-agent")
	req.Header.Set("X-StorageAPI-Token", "my-token")

	// Request handler
	handler := middleware.Wrap(
		mux,
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.OpenTelemetry(tel.TracerProvider(), tel.MeterProvider(), cfg),
	)

	// Send request
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.Equal(t, responseContent, rec.Body.String())

	// Send ignored requests
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/ignored-all", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, responseContent, rec.Body.String())
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/ignored-tracing", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, responseContent, rec.Body.String())

	// Assert spans (HTTP server metrics are disabled via noop MeterProvider)
	tel.AssertSpans(t, expectedSpans(tel), telemetry.WithSpanAttributeMapper(func(attr attribute.KeyValue) attribute.KeyValue {
		if attr.Key == "http.request_id" && len(attr.Value.AsString()) > 0 {
			return attribute.String(string(attr.Key), "<dynamic>")
		}
		if attr.Key == "http.response.header.x-request-id" && len(attr.Value.AsString()) > 0 {
			return attribute.String(string(attr.Key), "<dynamic>")
		}
		return attr
	}))
}

func expectedSpans(tel telemetry.ForTest) tracetest.SpanStubs {
	req1Context := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID:    tel.TraceID(1),
		SpanID:     tel.SpanID(1),
		TraceFlags: otelTrace.FlagsSampled,
	})
	return tracetest.SpanStubs{
		{
			Name:        "http.server.request",
			SpanKind:    otelTrace.SpanKindServer,
			SpanContext: req1Context,
			Status: trace.Status{
				Code:        codes.Error,
				Description: "",
			},
			Attributes: []attribute.KeyValue{
				attribute.String("server.address", "example.com"),
				attribute.String("http.request.method", "POST"),
				attribute.String("url.scheme", "http"),
				attribute.String("network.peer.address", "192.0.2.1"),
				attribute.Int("network.peer.port", 1234),
				attribute.String("user_agent.original", "my-user-agent"),
				attribute.String("client.address", "192.0.2.1"),
				attribute.String("url.path", "/api/item/123/my-secret-1"),
				attribute.String("url.query", "foo=bar&secret2=[redacted]&token=[redacted]"),
				attribute.String("network.protocol.version", "1.1"),
				attribute.String("http.request_id", "<dynamic>"),
				attribute.String("span.kind", "server"),
				attribute.String("span.type", "web"),
				attribute.String("http.header.x-storageapi-token", "****"),
				attribute.String("resource.name", "/api/item/:id/:secret1 MyEndpoint"),
				attribute.String("http.route", "/api/item/:id/:secret1"),
				attribute.String("http.route_param.id", "123"),
				attribute.String("http.route_param.secret1", "****"),
				attribute.String("http.target", "/api/item/123/****"),
				attribute.String("endpoint.service", "MyService"),
				attribute.String("endpoint.name", "MyEndpoint"),
				attribute.String("endpoint.name_full", "MyService.MyEndpoint"),
				attribute.String("http.response.header.x-request-id", "<dynamic>"),
				attribute.Int("http.response.body.size", len(responseContent)),
				attribute.Int("http.response.status_code", http.StatusInternalServerError),
			},
		},
	}
}

func TestOpenTelemetryMiddleware_RedactedLocationQuery(t *testing.T) {
	t.Parallel()

	const attrKey = "http.response.header.location"

	tests := []struct {
		name      string
		options   []middleware.Option
		locations []string
		expected  string
	}{
		{
			name:      "no query",
			options:   nil,
			locations: []string{"https://idp.example.com/authorize"},
			expected:  "https://idp.example.com/authorize",
		},
		{
			name:      "query and fragment",
			options:   nil,
			locations: []string{"https://idp.example.com/authorize?foo=1&state=abc&bar=2#frag?state=x"},
			expected:  "https://idp.example.com/authorize?foo=1&state=[redacted]&bar=2#frag?state=[redacted]",
		},
		{
			name:      "valueless param",
			options:   nil,
			locations: []string{"https://idp.example.com/authorize?state&foo=1"},
			expected:  "https://idp.example.com/authorize?state&foo=1",
		},
		{
			name:      "percent-encoded key",
			options:   nil,
			locations: []string{"https://idp.example.com/authorize?St%61te=abc&c%6fde=def&foo=1"},
			expected:  "https://idp.example.com/authorize?St%61te=[redacted]&c%6fde=[redacted]&foo=1",
		},
		{
			name:      "case-insensitive key",
			options:   nil,
			locations: []string{"https://idp.example.com/authorize?STATE=abc&Code=def"},
			expected:  "https://idp.example.com/authorize?STATE=[redacted]&Code=[redacted]",
		},
		{
			name:      "repeated key",
			options:   nil,
			locations: []string{"https://idp.example.com/authorize?state=a&state=b"},
			expected:  "https://idp.example.com/authorize?state=[redacted]&state=[redacted]",
		},
		{
			name:      "duplicate Location headers",
			options:   nil,
			locations: []string{"https://one.example.com/?foo=1", "https://two.example.com/?code=def&state=abc"},
			expected:  "https://one.example.com/?foo=1;https://two.example.com/?code=[redacted]&state=[redacted]",
		},
		{
			name:      "redacted header takes precedence",
			options:   []middleware.Option{middleware.WithRedactedHeader("Location")},
			locations: []string{"https://idp.example.com/authorize?foo=1&state=abc"},
			expected:  "****",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tel := telemetry.NewForTest(t)
			cfg := middleware.NewConfig(tc.options...)

			handler := middleware.Wrap(
				http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					for _, location := range tc.locations {
						w.Header().Add("Location", location)
					}
					w.WriteHeader(http.StatusFound)
				}),
				middleware.RequestInfo(),
				middleware.Filter(cfg),
				middleware.OpenTelemetry(tel.TracerProvider(), tel.MeterProvider(), cfg),
			)
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

			var actual string
			for _, span := range tel.Spans(t) {
				for _, attr := range span.Attributes {
					if string(attr.Key) == attrKey {
						actual = attr.Value.AsString()
					}
				}
			}
			assert.Equal(t, tc.expected, actual)
		})
	}
}

func TestOpenTelemetryMiddleware_RedactedRefererQuery(t *testing.T) {
	t.Parallel()

	tel := telemetry.NewForTest(t)
	cfg := middleware.NewConfig()
	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(http.StatusOK) }),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.OpenTelemetry(tel.TracerProvider(), tel.MeterProvider(), cfg),
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	req.Header.Set("Referer", "https://app.example.com/_proxy/callback?foo=1&Code=abc&%73tate=def#frag")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	var actual string
	for _, span := range tel.Spans(t) {
		for _, attr := range span.Attributes {
			if string(attr.Key) == "http.header.referer" {
				actual = attr.Value.AsString()
			}
		}
	}
	assert.Equal(t, "https://app.example.com/_proxy/callback?foo=1&Code=[redacted]&%73tate=[redacted]#frag", actual)
}

func TestOpenTelemetryMiddleware_AllowedHeaders(t *testing.T) {
	t.Parallel()

	tel := telemetry.NewForTest(t)
	cfg := middleware.NewConfig(middleware.WithAllowedHeaders("Content-Type", "Cache-Control"))

	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Session-Token", "response-secret")
			w.WriteHeader(http.StatusOK)
		}),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.OpenTelemetry(tel.TracerProvider(), tel.MeterProvider(), cfg),
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Api-Key", "request-secret")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	actual := map[string]string{}
	for _, span := range tel.Spans(t) {
		for _, attr := range span.Attributes {
			if strings.HasPrefix(string(attr.Key), "http.header.") || strings.HasPrefix(string(attr.Key), "http.response.header.") {
				actual[string(attr.Key)] = attr.Value.AsString()
			}
		}
	}
	assert.Equal(t, map[string]string{
		"http.header.content-type":           "text/plain",
		"http.response.header.cache-control": "no-cache",
	}, actual)
}

// Without redacted query params, the span keeps the query as sent, in one url.query attribute.
func TestOpenTelemetryMiddleware_QueryWithoutRedactedParams(t *testing.T) {
	t.Parallel()

	tel := telemetry.NewForTest(t)
	cfg := middleware.NewConfig(middleware.WithRedactedRouteParam("secret"), middleware.WithRedactedHeader("X-StorageAPI-Token"))

	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.OpenTelemetry(tel.TracerProvider(), tel.MeterProvider(), cfg),
	)
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?a=1&b=2", nil))

	var values []string
	for _, span := range tel.Spans(t) {
		for _, attr := range span.Attributes {
			if attr.Key == "url.query" {
				values = append(values, attr.Value.AsString())
			}
		}
	}
	assert.Equal(t, []string{"a=1&b=2"}, values)
}

func TestOpenTelemetryMiddleware_MasksSecretQueryValues(t *testing.T) {
	t.Parallel()

	tel := telemetry.NewForTest(t)
	cfg := middleware.NewConfig()
	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "https://idp.example.com/a?foo=visible&X-Amz-Security-Token=aws-secret")
			w.WriteHeader(http.StatusFound)
		}),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.OpenTelemetry(tel.TracerProvider(), tel.MeterProvider(), cfg),
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?foo=visible&X-Amz-Security-Token=aws-secret&api-key=my-key", nil)
	req.Header.Set("Referer", "https://app.example.com/cb?foo=visible&api-key=my-key")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	actual := map[string]string{}
	for _, span := range tel.Spans(t) {
		for _, attr := range span.Attributes {
			switch string(attr.Key) {
			case "url.query", "http.header.referer", "http.response.header.location":
				actual[string(attr.Key)] = attr.Value.AsString()
			}
		}
	}
	assert.Equal(t, map[string]string{
		"url.query":                     "foo=visible&X-Amz-Security-Token=[redacted]&api-key=[redacted]",
		"http.header.referer":           "https://app.example.com/cb?foo=visible&api-key=[redacted]",
		"http.response.header.location": "https://idp.example.com/a?foo=visible&X-Amz-Security-Token=[redacted]",
	}, actual)
}
