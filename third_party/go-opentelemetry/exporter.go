package telemetry

import (
	"context"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// guardedExporter is the last step before the exporter. It drops the CLIENT spans without a parent that a tracer
// of the raw SDK provider made, for example one taken from span.TracerProvider(), and redacts the rest when the url
// area is on.
type guardedExporter struct {
	sdktrace.SpanExporter
	redact bool
}

func (e guardedExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	kept := make([]sdktrace.ReadOnlySpan, 0, len(spans))
	for _, span := range spans {
		if span.SpanKind() == trace.SpanKindClient && !span.Parent().IsValid() {
			continue
		}
		if e.redact {
			span = redactSpan(span)
		}
		kept = append(kept, span)
	}
	if len(kept) == 0 {
		return nil
	}

	return e.SpanExporter.ExportSpans(ctx, kept)
}
