package proxy_test

import (
	"testing"

	kbotel "github.com/keboola/go-opentelemetry"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

type spanRecorder struct {
	exporter *tracetest.InMemoryExporter
}

// Spans returns the ended spans in the order they ended.
func (r *spanRecorder) Spans() []sdktrace.ReadOnlySpan {
	snapshots := r.exporter.GetSpans().Snapshots()
	spans := make([]sdktrace.ReadOnlySpan, len(snapshots))
	copy(spans, snapshots)
	return spans
}

// newSpanRecorder starts the telemetry as apps-proxy does, with the span processor of the context attributes, and
// records the spans in memory. Init sets the global providers, so the tests that use it must not run in parallel.
func newSpanRecorder(t *testing.T) (*kbotel.Telemetry, *spanRecorder) {
	t.Helper()

	for _, name := range []string{"OTEL_SDK_DISABLED", "OTEL_TRACES_SAMPLER", "OTEL_PROPAGATORS", "OTEL_METRICS_EXPORTER", "KBC_OTEL_REDACTION"} {
		t.Setenv(name, "")
	}

	tracerProvider := otel.GetTracerProvider()
	meterProvider := otel.GetMeterProvider()
	propagator := otel.GetTextMapPropagator()

	exporter := tracetest.NewInMemoryExporter()
	tel, err := kbotel.Init(
		t.Context(),
		kbotel.WithExporter(exporter),
		kbotel.WithMetricReader(sdkmetric.NewManualReader()),
		kbotel.WithSpanProcessor(telemetry.NewContextAttributesProcessor()),
	)
	if err != nil {
		t.Fatalf("telemetry init: %v", err)
	}
	t.Cleanup(func() {
		_ = tel.Shutdown(t.Context())
		otel.SetTracerProvider(tracerProvider)
		otel.SetMeterProvider(meterProvider)
		otel.SetTextMapPropagator(propagator)
	})

	return tel, &spanRecorder{exporter: exporter}
}
