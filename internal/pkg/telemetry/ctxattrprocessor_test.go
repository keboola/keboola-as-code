package telemetry_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

func TestContextAttributesProcessor(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(telemetry.NewContextAttributesProcessor()),
		sdktrace.WithSyncer(exporter),
	)
	tracer := provider.Tracer("test")

	ctx := ctxattr.ContextWith(t.Context(), attribute.String("foo", "bar"))
	ctx, parent := tracer.Start(ctx, "parent")
	_, child := tracer.Start(ctx, "child")
	child.End()
	parent.End()
	_, plain := tracer.Start(t.Context(), "plain")
	plain.End()

	spans := exporter.GetSpans()
	assert.Len(t, spans, 3)
	for _, span := range spans {
		keys := map[string]string{}
		for _, attr := range span.Attributes {
			keys[string(attr.Key)] = attr.Value.AsString()
		}
		assert.NotContains(t, keys, "trace_id", span.Name)
		assert.NotContains(t, keys, "span_id", span.Name)
		if span.Name == "plain" {
			assert.NotContains(t, keys, "foo")
			continue
		}
		assert.Equal(t, "bar", keys["foo"], span.Name)
	}
}
