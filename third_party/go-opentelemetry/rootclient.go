package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/trace"
)

// rootClientProvider makes no CLIENT span that has no parent. Such a span would start a trace that only the
// outgoing call knows about, and its context would be sent in the headers of that call.
type rootClientProvider struct {
	trace.TracerProvider
}

func (p rootClientProvider) Tracer(name string, opts ...trace.TracerOption) trace.Tracer {
	return rootClientTracer{p.TracerProvider.Tracer(name, opts...)}
}

type rootClientTracer struct {
	trace.Tracer
}

// Start returns a non-recording span and a context with an invalid span context for a CLIENT span without a parent.
// Propagators inject nothing from that context.
func (t rootClientTracer) Start(
	ctx context.Context,
	name string,
	opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	cfg := trace.NewSpanStartConfig(opts...)
	if cfg.SpanKind() == trace.SpanKindClient && (cfg.NewRoot() || !trace.SpanContextFromContext(ctx).IsValid()) {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
		return ctx, trace.SpanFromContext(ctx)
	}

	return t.Tracer.Start(ctx, name, opts...)
}
