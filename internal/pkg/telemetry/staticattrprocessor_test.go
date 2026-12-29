package telemetry_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

func TestStaticAttributesProcessor(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(telemetry.NewStaticAttributesProcessor(attribute.String("stream.components", "api,storage-writer"))),
		sdktrace.WithSyncer(exporter),
	)
	tracer := provider.Tracer("test")

	ctx, parent := tracer.Start(t.Context(), "parent")
	_, child := tracer.Start(ctx, "child")
	child.End()
	parent.End()

	spans := exporter.GetSpans()
	assert.Len(t, spans, 2)
	for _, span := range spans {
		assert.Contains(t, span.Attributes, attribute.String("stream.components", "api,storage-writer"), span.Name)
	}
}
