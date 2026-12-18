package telemetry

import (
	"context"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
)

type contextAttributesProcessor struct{}

// NewContextAttributesProcessor returns a span processor that adds the attributes of the context, see ctxattr,
// to every span at its start. Register it in the tracer provider, so it reaches also the spans of libraries.
func NewContextAttributesProcessor() sdktrace.SpanProcessor {
	return contextAttributesProcessor{}
}

func (contextAttributesProcessor) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	if attrs := ctxattr.Attributes(ctx).ToSlice(); len(attrs) > 0 {
		span.SetAttributes(attrs...)
	}
}

func (contextAttributesProcessor) OnEnd(sdktrace.ReadOnlySpan) {}

func (contextAttributesProcessor) Shutdown(context.Context) error { return nil }

func (contextAttributesProcessor) ForceFlush(context.Context) error { return nil }
