package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type staticAttributesProcessor struct {
	attrs []attribute.KeyValue
}

// NewStaticAttributesProcessor returns a span processor that adds the attributes to every span at its start.
// Use it for a value that describes the process but must be searchable on each span, not only on the resource.
func NewStaticAttributesProcessor(attrs ...attribute.KeyValue) sdktrace.SpanProcessor {
	return staticAttributesProcessor{attrs: attrs}
}

func (p staticAttributesProcessor) OnStart(_ context.Context, span sdktrace.ReadWriteSpan) {
	if len(p.attrs) > 0 {
		span.SetAttributes(p.attrs...)
	}
}

func (staticAttributesProcessor) OnEnd(sdktrace.ReadOnlySpan) {}

func (staticAttributesProcessor) Shutdown(context.Context) error { return nil }

func (staticAttributesProcessor) ForceFlush(context.Context) error { return nil }
