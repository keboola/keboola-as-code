package telemetry_test

import (
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/trace"
)

func TestTraceIDs_NoSpan(t *testing.T) {
	t.Parallel()

	traceID, spanID := telemetry.TraceIDs(t.Context())

	assert.Empty(t, traceID)
	assert.Empty(t, spanID)
}

func TestTraceIDs_ValidSpanContext(t *testing.T) {
	t.Parallel()

	traceID := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanID := trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	}))

	gotTraceID, gotSpanID := telemetry.TraceIDs(ctx)

	assert.Equal(t, "0102030405060708090a0b0c0d0e0f10", gotTraceID)
	assert.Equal(t, "0102030405060708", gotSpanID)
}
