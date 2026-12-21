// Package teltest helps tests of a service see the spans it makes.
package teltest

import (
	"slices"
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Recorder holds the spans that were ended.
type Recorder struct {
	tb       testing.TB
	exporter *tracetest.InMemoryExporter
	reader   *sdkmetric.ManualReader
}

// NewRecorder calls Init with an in-memory span exporter and an in-memory metric reader. The global providers and
// propagator are restored, and the telemetry is shut down, when the test ends. Because Init sets the globals, tests
// that use it must not run in parallel.
//
// opts are options of Init, for example telemetry.WithSpanProcessor to test the span processor of a service. The
// recorder reads the spans and the metrics from its own exporter and reader, so telemetry.WithExporter and
// telemetry.WithMetricReader have no effect.
//
// OpenTelemetry binds a tracer that was taken from the global provider before the first Init, for example in a
// package variable, to the provider of that first Init for good. In a test, take the tracer from the global provider
// when the code runs, or from the returned Telemetry.
func NewRecorder(tb testing.TB, opts ...telemetry.Option) (*telemetry.Telemetry, *Recorder) {
	tb.Helper()

	// Init reads these variables, so the env of the test process must not change what a test sees.
	for _, name := range []string{"OTEL_SDK_DISABLED", "OTEL_TRACES_SAMPLER", "OTEL_PROPAGATORS", "OTEL_METRICS_EXPORTER", "KBC_OTEL_REDACTION"} {
		tb.Setenv(name, "")
	}

	tracerProvider := otel.GetTracerProvider()
	meterProvider := otel.GetMeterProvider()
	propagator := otel.GetTextMapPropagator()

	exporter := tracetest.NewInMemoryExporter()
	reader := sdkmetric.NewManualReader()
	opts = append(slices.Clone(opts), telemetry.WithExporter(exporter), telemetry.WithMetricReader(reader))
	tel, err := telemetry.Init(tb.Context(), opts...)
	if err != nil {
		tb.Fatalf("telemetry init: %v", err)
	}
	tb.Cleanup(func() {
		_ = tel.Shutdown(tb.Context())
		otel.SetTracerProvider(tracerProvider)
		otel.SetMeterProvider(meterProvider)
		otel.SetTextMapPropagator(propagator)
	})

	return tel, &Recorder{tb: tb, exporter: exporter, reader: reader}
}

// Spans returns the ended spans in the order they ended.
func (r *Recorder) Spans() []sdktrace.ReadOnlySpan {
	snapshots := r.exporter.GetSpans().Snapshots()
	spans := make([]sdktrace.ReadOnlySpan, len(snapshots))
	copy(spans, snapshots)
	return spans
}

// ByName returns the ended spans with the given name.
func (r *Recorder) ByName(name string) []sdktrace.ReadOnlySpan {
	var spans []sdktrace.ReadOnlySpan
	for _, span := range r.Spans() {
		if span.Name() == name {
			spans = append(spans, span)
		}
	}
	return spans
}

// Metrics collects the metrics now and returns them, for example the Go runtime metrics and the metrics of the
// service.
func (r *Recorder) Metrics() []metricdata.Metrics {
	r.tb.Helper()

	var rm metricdata.ResourceMetrics
	if err := r.reader.Collect(r.tb.Context(), &rm); err != nil {
		r.tb.Fatalf("collect metrics: %v", err)
	}

	var metrics []metricdata.Metrics
	for _, scope := range rm.ScopeMetrics {
		metrics = append(metrics, scope.Metrics...)
	}
	return metrics
}

// Metric collects the metrics now and returns the one with the given name.
func (r *Recorder) Metric(name string) (metricdata.Metrics, bool) {
	r.tb.Helper()

	for _, m := range r.Metrics() {
		if m.Name == name {
			return m, true
		}
	}
	return metricdata.Metrics{}, false
}
