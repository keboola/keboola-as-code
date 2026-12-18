package telemetry

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

func TestSpan_End_RecordsErrorStackTrace(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	_, otelSpan := tp.Tracer("test").Start(t.Context(), "span")

	err := errors.New("my error")
	(&span{span: otelSpan}).End(&err)

	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	require.Len(t, spans[0].Events, 1)
	attrs := map[string]string{}
	for _, kv := range spans[0].Events[0].Attributes {
		attrs[string(kv.Key)] = kv.Value.Emit()
	}
	assert.Equal(t, "my error", attrs["exception.message"])
	assert.Contains(t, attrs["exception.stacktrace"], "TestSpan_End_RecordsErrorStackTrace")
	assert.Contains(t, attrs["exception.stacktrace"], "span_test.go")
}
