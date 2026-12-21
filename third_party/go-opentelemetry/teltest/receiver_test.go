package teltest_test

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/keboola/go-opentelemetry/telhttp"
	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	tracev1 "go.opentelemetry.io/proto/slim/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func setenv(t *testing.T, env []string) {
	t.Helper()

	for _, entry := range env {
		name, value, found := strings.Cut(entry, "=")
		require.True(t, found, entry)
		t.Setenv(name, value)
	}
}

func spanNamed(spans []*tracev1.Span, name string) *tracev1.Span {
	for _, span := range spans {
		if span.GetName() == name {
			return span
		}
	}
	return nil
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestReceiver_GetsTheSpansAndMetricsOfARealInit(t *testing.T) {
	receiver := teltest.NewReceiver(t)
	setenv(t, receiver.Env())

	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	span.End()
	require.NoError(t, tel.Shutdown(t.Context()))

	require.NotNil(t, spanNamed(receiver.Spans(), "operation"))
	names := make([]string, 0, 8)
	for _, metric := range receiver.Metrics() {
		names = append(names, metric.GetName())
	}
	assert.Contains(t, names, "go.goroutine.count")
	assert.NotContains(t, names, "go.schedule.duration")
}

// The shape of the export test of a service: the real handler, the real Init, the receiver.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestReceiver_ExportTestOfAHandler(t *testing.T) {
	receiver := teltest.NewReceiver(t)
	setenv(t, receiver.Env())
	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	handler := telhttp.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/items", nil)
	req.Header.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	require.NoError(t, tel.Shutdown(t.Context()))

	require.Len(t, receiver.Spans(), 1)
	span := receiver.Spans()[0]
	assert.Equal(t, tracev1.Span_SPAN_KIND_SERVER, span.GetKind())
	assert.Equal(t, "0af7651916cd43dd8448eb211c80319c", trace.TraceID(span.GetTraceId()).String())
	assert.Equal(t, "b7ad6b7169203331", trace.SpanID(span.GetParentSpanId()).String())
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestReceiver_RootClientSpansAreNotSent(t *testing.T) {
	receiver := teltest.NewReceiver(t)
	setenv(t, receiver.Env())
	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)

	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "call", trace.WithSpanKind(trace.SpanKindClient))
	span.End()
	require.NoError(t, tel.Shutdown(t.Context()))

	assert.Empty(t, receiver.Spans())
}

func TestReceiver_AnswersABrokenBodyWithBadRequest(t *testing.T) {
	t.Parallel()

	receiver := teltest.NewReceiver(t)
	endpoint := receiverEndpoint(t, receiver)

	for _, path := range []string{"/v1/traces", "/v1/metrics"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint+path, bytes.NewReader([]byte("not protobuf \xff")))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, path)
	}
	assert.Empty(t, receiver.Spans())
	assert.Empty(t, receiver.Metrics())
}

func TestReceiver_AcceptsGzipBodies(t *testing.T) {
	t.Parallel()

	receiver := teltest.NewReceiver(t)
	endpoint := receiverEndpoint(t, receiver)
	request := &collectortrace.ExportTraceServiceRequest{ResourceSpans: []*tracev1.ResourceSpans{{
		ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{{Name: "zipped"}}}},
	}}}
	body, err := proto.Marshal(request)
	require.NoError(t, err)

	post := func(payload []byte) int {
		var zipped bytes.Buffer
		writer := gzip.NewWriter(&zipped)
		_, err := writer.Write(payload)
		require.NoError(t, err)
		require.NoError(t, writer.Close())

		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint+"/v1/traces", &zipped)
		require.NoError(t, err)
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode
	}

	assert.Equal(t, http.StatusOK, post(body))
	assert.NotNil(t, spanNamed(receiver.Spans(), "zipped"))

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint+"/v1/traces", strings.NewReader("not gzip"))
	require.NoError(t, err)
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func receiverEndpoint(tb testing.TB, receiver *teltest.Receiver) string {
	tb.Helper()

	for _, entry := range receiver.Env() {
		if value, found := strings.CutPrefix(entry, "OTEL_EXPORTER_OTLP_ENDPOINT="); found {
			return value
		}
	}
	tb.Fatal("no endpoint in Env")
	return ""
}

// The variables of the test process must not send the telemetry anywhere else than to the receiver.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestReceiver_EnvWinsOverTheEnvOfTheTestProcess(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://127.0.0.1:1/v1/traces")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://127.0.0.1:1/v1/metrics")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_off")
	t.Setenv("OTEL_PROPAGATORS", "none")
	receiver := teltest.NewReceiver(t)
	setenv(t, receiver.Env())

	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	span.End()
	require.NoError(t, tel.Shutdown(t.Context()))

	require.NotNil(t, spanNamed(receiver.Spans(), "operation"))
	assert.NotEmpty(t, receiver.Metrics())
}

// A test process that turns the redaction off must still see the redaction of the real platform.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestReceiver_EnvKeepsTheRedactionOnWhateverTheEnvSays(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "off")
	receiver := teltest.NewReceiver(t)
	setenv(t, receiver.Env())

	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	ctx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	_, client := tel.TracerProvider().Tracer("test").Start(ctx, "call", trace.WithSpanKind(trace.SpanKindClient))
	client.SetAttributes(attribute.String("url.full", "https://h.example.com/p?token=SECRET"))
	client.End()
	parent.End()
	require.NoError(t, tel.Shutdown(t.Context()))

	span := spanNamed(receiver.Spans(), "call")
	require.NotNil(t, span)
	var urlFull string
	for _, kv := range span.GetAttributes() {
		if kv.GetKey() == "url.full" {
			urlFull = kv.GetValue().GetStringValue()
		}
	}
	assert.Equal(t, "https://h.example.com", urlFull)
}
