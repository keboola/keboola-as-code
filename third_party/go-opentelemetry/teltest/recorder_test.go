package teltest_test

import (
	"context"
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_SeesEndedSpans(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)

	_, first := tel.TracerProvider().Tracer("test").Start(t.Context(), "first")
	first.End()
	_, second := otel.Tracer("test").Start(t.Context(), "second")
	second.End()

	require.Len(t, recorder.Spans(), 2)
	assert.Equal(t, "first", recorder.Spans()[0].Name())
	assert.Equal(t, "second", recorder.Spans()[1].Name())
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_ByName(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)

	for _, name := range []string{"a", "b", "a"} {
		_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), name)
		span.End()
	}

	assert.Len(t, recorder.ByName("a"), 2)
	assert.Len(t, recorder.ByName("b"), 1)
	assert.Empty(t, recorder.ByName("c"))
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_RestoresGlobalsOnCleanup(t *testing.T) {
	tracerBefore := otel.GetTracerProvider()
	propagatorBefore := otel.GetTextMapPropagator()

	t.Run("recorder", func(t *testing.T) {
		teltest.NewRecorder(t)
		assert.NotEqual(t, tracerBefore, otel.GetTracerProvider())
	})

	assert.Equal(t, tracerBefore, otel.GetTracerProvider())
	assert.Equal(t, propagatorBefore, otel.GetTextMapPropagator())
}

//nolint:paralleltest // Init sets the global tracer and meter providers.
func TestNewRecorder_Metrics_HasRuntimeMetrics(t *testing.T) {
	_, recorder := teltest.NewRecorder(t)

	names := map[string]bool{}
	for _, m := range recorder.Metrics() {
		names[m.Name] = true
	}

	assert.True(t, names["go.goroutine.count"])
	assert.False(t, names["go.schedule.duration"])
}

//nolint:paralleltest // Init sets the global tracer and meter providers.
func TestNewRecorder_Metrics_SeesApplicationMetrics(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)

	counter, err := tel.MeterProvider().Meter("test").Int64Counter("app.requests")
	require.NoError(t, err)
	counter.Add(t.Context(), 2)

	metric, ok := recorder.Metric("app.requests")
	require.True(t, ok)
	sum, ok := metric.Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assert.Equal(t, int64(2), sum.DataPoints[0].Value)
	_, found := recorder.Metric("app.unknown")
	assert.False(t, found)
}

//nolint:paralleltest // Init sets the global tracer and meter providers.
func TestNewRecorder_RestoresGlobalMeterProviderOnCleanup(t *testing.T) {
	before := otel.GetMeterProvider()

	t.Run("recorder", func(t *testing.T) {
		teltest.NewRecorder(t)
		assert.NotEqual(t, before, otel.GetMeterProvider())
	})

	assert.Equal(t, before, otel.GetMeterProvider())
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_IgnoresTheEnvOfTheTestProcess(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_off")
	t.Setenv("OTEL_PROPAGATORS", "baggage")

	tel, recorder := teltest.NewRecorder(t)
	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	span.End()

	assert.Len(t, recorder.Spans(), 1)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_KeepsTheRedactionOnWhateverTheEnvSays(t *testing.T) {
	t.Setenv("KBC_OTEL_REDACTION", "off")

	tel, recorder := teltest.NewRecorder(t)
	ctx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	_, call := tel.TracerProvider().Tracer("test").Start(ctx, "call", trace.WithSpanKind(trace.SpanKindClient))
	call.SetAttributes(attribute.String("url.full", "https://example.com/path?token=abc"))
	call.End()
	parent.End()

	spans := recorder.ByName("call")
	require.Len(t, spans, 1)
	assert.Contains(t, spans[0].Attributes(), attribute.String("url.full", "https://example.com"))
}

// requestIDProcessor puts an attribute on every span when it starts, as a service does with the fields of a request.
type requestIDProcessor struct{}

func (requestIDProcessor) OnStart(_ context.Context, span sdktrace.ReadWriteSpan) {
	span.SetAttributes(attribute.String("request.id", "r-1"))
}
func (requestIDProcessor) OnEnd(sdktrace.ReadOnlySpan)      {}
func (requestIDProcessor) Shutdown(context.Context) error   { return nil }
func (requestIDProcessor) ForceFlush(context.Context) error { return nil }

// A service tests its own span processor with the recorder, without a copy of the recorder.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_TakesTheOptionsOfInit(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t, telemetry.WithSpanProcessor(requestIDProcessor{}))

	_, first := tel.TracerProvider().Tracer("test").Start(t.Context(), "first")
	first.End()
	_, second := otel.Tracer("test").Start(t.Context(), "second")
	second.End()

	require.Len(t, recorder.Spans(), 2)
	for _, span := range recorder.Spans() {
		assert.Contains(t, span.Attributes(), attribute.String("request.id", "r-1"), span.Name())
	}
}

// The recorder reads the spans from its own exporter, so an option that replaces the exporter must not take them away.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestNewRecorder_KeepsItsExporterWhateverTheOptionsSay(t *testing.T) {
	other := tracetest.NewInMemoryExporter()
	tel, recorder := teltest.NewRecorder(t, telemetry.WithExporter(other))

	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	span.End()

	assert.Len(t, recorder.Spans(), 1)
	assert.Empty(t, other.GetSpans())
}
