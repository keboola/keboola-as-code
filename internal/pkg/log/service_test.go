package log

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func TestServiceLogger_VerboseFalse(t *testing.T) {
	t.Parallel()

	var out strings.Builder
	logger := NewServiceLogger(&out, false).WithComponent("component1")

	// Log messages
	logger.Debug(t.Context(), "Debug msg")
	logger.Info(t.Context(), "Info msg")
	logger.Warn(t.Context(), "Warn msg")
	logger.Error(t.Context(), "Error msg")

	// Log messages with a different component
	logger = logger.WithComponent("component2")
	logger.Debug(t.Context(), "Debug msg")
	logger.Info(t.Context(), "Info msg")
	logger.Warn(t.Context(), "Warn msg")
	logger.Error(t.Context(), "Error msg")

	// Assert
	expected := `
{"level":"info","message":"Info msg","component":"component1"}
{"level":"warn","message":"Warn msg","component":"component1"}
{"level":"error","message":"Error msg","component":"component1"}
{"level":"info","message":"Info msg","component":"component1.component2"}
{"level":"warn","message":"Warn msg","component":"component1.component2"}
{"level":"error","message":"Error msg","component":"component1.component2"}
`
	AssertJSONMessages(t, expected, out.String())
}

func TestServiceLogger_VerboseTrue(t *testing.T) {
	t.Parallel()

	var out strings.Builder
	logger := NewServiceLogger(&out, true).WithComponent("component1")

	// Log messages
	logger.Debug(t.Context(), "Debug msg")
	logger.Info(t.Context(), "Info msg")
	logger.Warn(t.Context(), "Warn msg")
	logger.Error(t.Context(), "Error msg")

	// Log messages with a different component
	logger = logger.WithComponent("component2")
	logger.Debug(t.Context(), "Debug msg")
	logger.Info(t.Context(), "Info msg")
	logger.Warn(t.Context(), "Warn msg")
	logger.Error(t.Context(), "Error msg")

	// Assert
	expected := `
{"level":"debug","message":"Debug msg","component":"component1"}
{"level":"info","message":"Info msg","component":"component1"}
{"level":"warn","message":"Warn msg","component":"component1"}
{"level":"error","message":"Error msg","component":"component1"}
{"level":"debug","message":"Debug msg","component":"component1.component2"}
{"level":"info","message":"Info msg","component":"component1.component2"}
{"level":"warn","message":"Warn msg","component":"component1.component2"}
{"level":"error","message":"Error msg","component":"component1.component2"}
`
	AssertJSONMessages(t, expected, out.String())
}

func TestServiceLogger_WithTraceIDs(t *testing.T) {
	t.Parallel()

	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), spanCtx)

	var out strings.Builder
	logger := NewServiceLogger(&out, false, WithTraceIDs()).WithComponent("component1").With(attribute.String("foo", "bar"))
	logger.Info(ctx, "With span")
	logger.Info(t.Context(), "Without span")

	expected := `
{"level":"info","message":"With span","foo":"bar","component":"component1","trace_id":"01000000000000000000000000000000","span_id":"0200000000000000"}
{"level":"info","message":"Without span","foo":"bar","component":"component1"}
`
	AssertJSONMessages(t, expected, out.String())

	// AssertJSONMessages ignores unexpected keys.
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 2)
	assert.NotContains(t, lines[1], "trace_id")
	assert.NotContains(t, lines[1], "span_id")
}

func TestServiceLogger_WithoutTraceIDs(t *testing.T) {
	t.Parallel()

	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx := trace.ContextWithSpanContext(t.Context(), spanCtx)

	var out strings.Builder
	NewServiceLogger(&out, false).Info(ctx, "With span")

	AssertJSONMessages(t, `{"level":"info","message":"With span"}`, out.String())
	assert.NotContains(t, out.String(), "trace_id")
	assert.NotContains(t, out.String(), "span_id")
}
