package telemetry_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func startClient(ctx context.Context, provider trace.TracerProvider, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	opts = append([]trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindClient)}, opts...)
	return provider.Tracer("test").Start(ctx, "call", opts...)
}

func injected(ctx context.Context) propagation.HeaderCarrier {
	headers := propagation.HeaderCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, headers)
	return headers
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRootClient_NoSpanAndNoHeadersWithoutParent(t *testing.T) {
	tel, exporter := initRecording(t)

	providers := map[string]trace.TracerProvider{"returned": tel.TracerProvider(), "global": otel.GetTracerProvider()}
	for name, provider := range providers {
		t.Run(name, func(t *testing.T) {
			ctx, span := startClient(t.Context(), provider)
			assert.False(t, span.IsRecording())
			span.End()

			assert.False(t, trace.SpanContextFromContext(ctx).IsValid())
			assert.Empty(t, injected(ctx))
		})
	}
	assert.Empty(t, exporter.GetSpans())
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRootClient_NewRootIgnoresTheParent(t *testing.T) {
	tel, exporter := initRecording(t)
	parentCtx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	require.True(t, trace.SpanContextFromContext(parentCtx).IsValid())

	ctx, span := startClient(parentCtx, tel.TracerProvider(), trace.WithNewRoot())
	assert.False(t, span.IsRecording())
	span.End()
	parent.End()

	assert.Empty(t, injected(ctx))
	require.Len(t, exporter.GetSpans(), 1)
	assert.Equal(t, "parent", exporter.GetSpans()[0].Name)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRootClient_UnderALocalParentTheSpanIsRecordedAndInjected(t *testing.T) {
	tel, exporter := initRecording(t)
	parentCtx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")

	ctx, span := startClient(parentCtx, tel.TracerProvider())
	headers := injected(ctx)
	span.End()
	parent.End()

	assert.True(t, span.SpanContext().IsValid())
	assert.Equal(t, parent.SpanContext().TraceID().String(), span.SpanContext().TraceID().String())
	assert.Contains(t, headers.Get("Traceparent"), span.SpanContext().SpanID().String())
	assert.Len(t, exporter.GetSpans(), 2)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRootClient_UnderARemoteParentTheSpanIsRecorded(t *testing.T) {
	tel, exporter := initRecording(t)
	carrier := propagation.HeaderCarrier{}
	carrier.Set("Traceparent", traceparentHeader)
	ctx := otel.GetTextMapPropagator().Extract(t.Context(), carrier)

	_, span := startClient(ctx, tel.TracerProvider())
	assert.True(t, span.IsRecording())
	span.End()

	require.Len(t, exporter.GetSpans(), 1)
	assert.Equal(t, traceIDHex, exporter.GetSpans()[0].SpanContext.TraceID().String())
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestRootClient_OtherKindsWithoutParentAreRecorded(t *testing.T) {
	tel, exporter := initRecording(t)

	kinds := []trace.SpanKind{
		trace.SpanKindInternal, trace.SpanKindServer, trace.SpanKindProducer, trace.SpanKindConsumer,
	}
	for _, kind := range kinds {
		_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), kind.String(), trace.WithSpanKind(kind))
		span.End()
	}

	assert.Len(t, exporter.GetSpans(), len(kinds))
}

// A tracer taken from span.TracerProvider() is the raw SDK provider, which has no rule. The export backstop drops
// what that provider made as a root CLIENT span.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestExport_DropsRootClientSpanFromTheRawProvider(t *testing.T) {
	tel, exporter := initRecording(t)
	parentCtx, parent := tel.TracerProvider().Tracer("test").Start(t.Context(), "parent")
	raw := parent.TracerProvider()

	_, rootClient := startClient(t.Context(), raw)
	rootClient.End()
	_, childClient := startClient(parentCtx, raw)
	childClient.End()
	parent.End()

	names := make([]string, 0, 2)
	for _, span := range exporter.GetSpans() {
		names = append(names, span.Name)
	}
	assert.Equal(t, []string{"call", "parent"}, names)
	assert.Equal(t, parent.SpanContext().SpanID(), exporter.GetSpans()[0].Parent.SpanID())
}
