package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/trace"
)

// TraceIDs returns the hex trace id and span id of the current span, for the log fields `trace_id` and `span_id`.
// Both are empty when ctx has no valid span.
func TraceIDs(ctx context.Context) (traceID, spanID string) {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return "", ""
	}
	return sc.TraceID().String(), sc.SpanID().String()
}
