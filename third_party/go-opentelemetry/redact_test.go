package telemetry_test

import (
	"errors"
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const secretURL = "https://user:pw@api.example.com:8443/v1/items?token=secret#frag"

func attrValue(span sdktrace.ReadOnlySpan, key string) (attribute.Value, bool) {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// ended runs fn on a span of the given kind under a local parent, and returns the exported span.
func ended(t *testing.T, kind trace.SpanKind, fn func(span trace.Span)) sdktrace.ReadOnlySpan {
	t.Helper()

	tel, exporter := initRecording(t)
	ctx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	_, span := tel.TracerProvider().Tracer("test").Start(ctx, "operation", trace.WithSpanKind(kind))
	fn(span)
	span.End()
	parent.End()

	for _, exported := range exporter.GetSpans().Snapshots() {
		if exported.Name() == "operation" {
			return exported
		}
	}
	require.Fail(t, "the span was not exported")
	return nil
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_ClientSpanKeepsOnlyTheOriginOfTheURL(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	span := ended(t, trace.SpanKindClient, func(span trace.Span) {
		span.SetAttributes(
			attribute.String("url.full", secretURL),
			attribute.String("http.url", secretURL),
			attribute.String("url.original", secretURL),
			attribute.String("url.path", "/v1/items"),
			attribute.String("url.query", "token=secret"),
			attribute.String("url.fragment", "frag"),
			attribute.String("http.target", "/v1/items?token=secret"),
			attribute.String("server.address", "api.example.com"),
		)
	})

	for _, key := range []string{"url.full", "http.url", "url.original"} {
		value, ok := attrValue(span, key)
		require.True(t, ok, key)
		assert.Equal(t, "https://api.example.com:8443", value.AsString(), key)
	}
	for _, key := range []string{"url.path", "url.query", "url.fragment", "http.target"} {
		_, ok := attrValue(span, key)
		assert.False(t, ok, key)
	}
	value, ok := attrValue(span, "server.address")
	require.True(t, ok)
	assert.Equal(t, "api.example.com", value.AsString())
}

// The URL of a request that a service received keeps its path. User info and the values of secret query keys go.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_OwnRequestURLOnServerInternalAndConsumerSpans(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	for _, kind := range []trace.SpanKind{trace.SpanKindServer, trace.SpanKindInternal, trace.SpanKindConsumer} {
		t.Run(kind.String(), func(t *testing.T) {
			span := ended(t, kind, func(span trace.Span) {
				span.SetAttributes(
					attribute.String("url.path", "/v1/items"),
					attribute.String("url.full", secretURL),
					attribute.String("url.query", "code=SECRET1&page=2"),
					attribute.String("http.target", "/cb?token=SECRET2&limit=10"),
					attribute.String("http.url", secretURL),
					attribute.String("url.original", secretURL),
				)
			})

			want := map[string]string{
				"url.path":     "/v1/items",
				"url.full":     "https://api.example.com:8443/v1/items?token=[redacted]#frag",
				"url.query":    "code=[redacted]&page=2",
				"http.target":  "/cb?token=[redacted]&limit=10",
				"http.url":     "https://api.example.com:8443/v1/items?token=[redacted]#frag",
				"url.original": "https://api.example.com:8443/v1/items?token=[redacted]#frag",
			}
			for key, expected := range want {
				value, ok := attrValue(span, key)
				require.True(t, ok, key)
				assert.Equal(t, expected, value.AsString(), key)
			}
		})
	}
}

// A URL in a value is cut to its host, or loses the secret query values after a space.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_OwnRequestURLWithAURLInAValue(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	tests := []struct{ name, rd, want string }{
		{
			"a space in the path",
			"%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fteam%20folder%3Ftoken%3DSECRET-CANARY",
			"/app?next=https://a.test folder?token=[redacted]",
		},
		{
			"a JSON state",
			"%2Fapp%3Fnext%3Dhttps%3A%2F%2Fidp.test%2Fauth%3Fstate%3D%257B%2522csrf%2522%253A%2522TAIL%2522%257D",
			"/app?next=https://idp.test",
		},
	}
	for _, tt := range tests {
		for _, kind := range []trace.SpanKind{trace.SpanKindServer, trace.SpanKindInternal, trace.SpanKindConsumer} {
			t.Run(tt.name+" "+kind.String(), func(t *testing.T) {
				span := ended(t, kind, func(span trace.Span) {
					span.SetAttributes(
						attribute.String("http.target", "/cb?rd="+tt.rd),
						attribute.String("url.query", "rd="+tt.rd),
					)
				})

				target, _ := attrValue(span, "http.target")
				assert.Equal(t, "/cb?rd="+tt.want, target.AsString())
				query, _ := attrValue(span, "url.query")
				assert.Equal(t, "rd="+tt.want, query.AsString())
			})
		}
	}
}

// A question mark inside a key does not hide the name before it.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_OwnRequestURLWithAQuestionMarkInAKey(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	for _, kind := range []trace.SpanKind{trace.SpanKindServer, trace.SpanKindInternal, trace.SpanKindConsumer} {
		t.Run(kind.String(), func(t *testing.T) {
			span := ended(t, kind, func(span trace.Span) {
				span.SetAttributes(
					attribute.String("http.target", "/cb?access_token?type=SECRET-CANARY"),
					attribute.String("url.query", "access_token?type=SECRET-CANARY"),
				)
			})

			target, _ := attrValue(span, "http.target")
			assert.Equal(t, "/cb?access_token?type=[redacted]", target.AsString())
			query, _ := attrValue(span, "url.query")
			assert.Equal(t, "access_token?type=[redacted]", query.AsString())
		})
	}
}

// A URL in an attribute of a span link is a text, as in an attribute of the span.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_URLInAnAttributeOfASpanLink(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	linked := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
	})
	for _, kind := range []trace.SpanKind{trace.SpanKindClient, trace.SpanKindServer, trace.SpanKindInternal} {
		t.Run(kind.String(), func(t *testing.T) {
			span := ended(t, kind, func(span trace.Span) {
				span.AddLink(trace.Link{
					SpanContext: linked,
					Attributes: []attribute.KeyValue{
						attribute.String("url.full", "https://h.example.com/p?token=SECRET"),
						attribute.StringSlice("urls", []string{"https://a.example.com/x?code=S", "plain"}),
						attribute.Int("count", 3),
					},
				})
			})

			require.Len(t, span.Links(), 1)
			link := span.Links()[0]
			assert.Equal(t, linked.TraceID(), link.SpanContext.TraceID())
			assert.ElementsMatch(t, []attribute.KeyValue{
				attribute.String("url.full", "https://h.example.com"),
				attribute.StringSlice("urls", []string{"https://a.example.com", "plain"}),
				attribute.Int("count", 3),
			}, link.Attributes)
		})
	}
}

// An ampersand in the path is not the start of a query pair.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_OwnRequestURLWithAnAmpersandInThePath(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	for _, kind := range []trace.SpanKind{trace.SpanKindServer, trace.SpanKindInternal, trace.SpanKindConsumer} {
		t.Run(kind.String(), func(t *testing.T) {
			span := ended(t, kind, func(span trace.Span) {
				span.SetAttributes(
					attribute.String("http.target", "/a&b?code=SECRET1&page=2"),
					attribute.String("url.full", "https://api.example.com/a&b?code=SECRET2"),
				)
			})

			target, _ := attrValue(span, "http.target")
			assert.Equal(t, "/a&b?code=[redacted]&page=2", target.AsString())
			full, _ := attrValue(span, "url.full")
			assert.Equal(t, "https://api.example.com/a&b?code=[redacted]", full.AsString())
		})
	}
}

// A URL in any other string attribute is a text, as in the PHP bundle.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_URLInAnyStringAttributeOfAnySpan(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	for _, kind := range []trace.SpanKind{
		trace.SpanKindClient, trace.SpanKindServer, trace.SpanKindInternal, trace.SpanKindProducer,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			span := ended(t, kind, func(span trace.Span) {
				span.SetAttributes(
					attribute.String("callback", "https://h.example.com/p?token=SECRET"),
					attribute.StringSlice("urls", []string{"https://a.example.com/x?code=S", "plain"}),
					attribute.Int("count", 3),
				)
			})

			callback, _ := attrValue(span, "callback")
			assert.Equal(t, "https://h.example.com", callback.AsString())
			urls, _ := attrValue(span, "urls")
			assert.Equal(t, []string{"https://a.example.com", "plain"}, urls.AsStringSlice())
			count, _ := attrValue(span, "count")
			assert.Equal(t, int64(3), count.AsInt64())
		})
	}
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_URLInTextsOfAnySpan(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")

	for _, kind := range []trace.SpanKind{trace.SpanKindClient, trace.SpanKindServer, trace.SpanKindInternal} {
		t.Run(kind.String(), func(t *testing.T) {
			span := ended(t, kind, func(span trace.Span) {
				err := errors.New(`Get "` + secretURL + `": connection refused`)
				span.RecordError(err, trace.WithAttributes(attribute.String("exception.stacktrace", "at "+secretURL)))
				span.AddEvent("retry "+secretURL, trace.WithAttributes(attribute.Int("attempt", 2)))
				span.SetStatus(codes.Error, "failed "+secretURL)
			})

			assert.Equal(t, "failed https://api.example.com:8443", span.Status().Description)
			require.Len(t, span.Events(), 2)
			exception := span.Events()[0]
			assert.Equal(t, "exception", exception.Name)
			values := map[string]string{}
			for _, kv := range exception.Attributes {
				values[string(kv.Key)] = kv.Value.AsString()
			}
			assert.Equal(t, `Get "https://api.example.com:8443": connection refused`, values["exception.message"])
			assert.Equal(t, "at https://api.example.com:8443", values["exception.stacktrace"])
			assert.Equal(t, "retry https://api.example.com:8443", span.Events()[1].Name)
			assert.Equal(t, int64(2), span.Events()[1].Attributes[0].Value.AsInt64())
		})
	}
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_URLInTheNameOfAnySpan(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "")
	tel, exporter := initRecording(t)

	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "fetch "+secretURL)
	span.End()

	spans := exporter.GetSpans().Snapshots()
	require.Len(t, spans, 1)
	assert.Equal(t, "fetch https://api.example.com:8443", spans[0].Name())
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRedaction_OffKeepsEverything(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "off")

	span := ended(t, trace.SpanKindClient, func(span trace.Span) {
		span.SetAttributes(attribute.String("url.full", secretURL))
		span.SetStatus(codes.Error, "failed "+secretURL)
	})

	full, _ := attrValue(span, "url.full")
	assert.Equal(t, secretURL, full.AsString())
	assert.Equal(t, "failed "+secretURL, span.Status().Description)
}

func TestRedactURL_MasksSecretQueryValuesAndKeepsTheRest(t *testing.T) {
	t.Parallel()

	assert.Equal(
		t,
		"https://api.example.com:8443/v1/items?limit=10&token=[redacted]&filter=a",
		telemetry.RedactURL("https://user:pw@api.example.com:8443/v1/items?limit=10&token=secret&filter=a"),
	)
	assert.Equal(t, "/cb?code=[redacted]&page=2", telemetry.RedactURL("/cb?code=secret&page=2"))
	assert.Equal(t, "/v1/items", telemetry.RedactURL("/v1/items"))
	assert.Equal(t, "/a&b?code=[redacted]", telemetry.RedactURL("/a&b?code=SECRET"))
}
