package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestStartUnit_IsARootSpanWhateverTheContext(t *testing.T) {
	tel, exporter := initRecording(t)
	loopCtx, loop := tel.TracerProvider().Tracer("test").Start(t.Context(), "loop")

	ctx, end := telemetry.StartUnit(loopCtx, "process job")
	assert.Equal(t, trace.SpanContextFromContext(ctx).SpanID(), trace.SpanFromContext(ctx).SpanContext().SpanID())
	assert.NotEqual(t, loop.SpanContext().TraceID(), trace.SpanContextFromContext(ctx).TraceID())
	end(nil)
	loop.End()

	unit := exporter.GetSpans()[0]
	assert.Equal(t, "process job", unit.Name)
	assert.False(t, unit.Parent.IsValid())
	assert.Equal(t, trace.SpanKindInternal, unit.SpanKind)
	assert.Equal(t, codes.Unset, unit.Status.Code)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestStartUnit_KindFromOptions(t *testing.T) {
	_, exporter := initRecording(t)

	_, end := telemetry.StartUnit(t.Context(), "consume", trace.WithSpanKind(trace.SpanKindConsumer))
	end(nil)

	require.Len(t, exporter.GetSpans(), 1)
	assert.Equal(t, trace.SpanKindConsumer, exporter.GetSpans()[0].SpanKind)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestStartUnit_RecordsTheError(t *testing.T) {
	_, exporter := initRecording(t)

	run := func() (err error) {
		_, end := telemetry.StartUnit(t.Context(), "process job")
		defer end(&err)

		return errors.New("boom")
	}
	require.Error(t, run())

	require.Len(t, exporter.GetSpans(), 1)
	span := exporter.GetSpans()[0]
	assert.Equal(t, codes.Error, span.Status.Code)
	assert.Equal(t, "boom", span.Status.Description)
	require.Len(t, span.Events, 1)
	assert.Equal(t, "exception", span.Events[0].Name)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestStartUnit_PanicSetsErrorAndPanicsAgain(t *testing.T) {
	_, exporter := initRecording(t)

	run := func() (err error) {
		_, end := telemetry.StartUnit(t.Context(), "process job")
		defer end(&err)

		panic("boom")
	}
	assert.PanicsWithValue(t, "boom", func() { _ = run() })

	require.Len(t, exporter.GetSpans(), 1)
	span := exporter.GetSpans()[0]
	assert.Equal(t, codes.Error, span.Status.Code)
	assert.Equal(t, "panic", span.Status.Description)
	require.Len(t, span.Events, 1)
	assert.Equal(t, "exception", span.Events[0].Name)
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestSlogHandler_AddsTraceIDsOfTheContext(t *testing.T) {
	tel, _ := initRecording(t)
	ctx, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	defer span.End()
	var out bytes.Buffer
	logger := slog.New(telemetry.SlogHandler(slog.NewJSONHandler(&out, nil)))

	logger.With("a", 1).InfoContext(ctx, "message", "b", 2)

	var line map[string]any
	require.NoError(t, json.Unmarshal(out.Bytes(), &line))
	traceID, spanID := telemetry.TraceIDs(ctx)
	assert.Equal(t, traceID, line["trace_id"])
	assert.Equal(t, spanID, line["span_id"])
	assert.InEpsilon(t, 1, line["a"], 0)
	assert.InEpsilon(t, 2, line["b"], 0)
}

// slog adds the attributes of a record to the open group, so a logger with a group carries the ids there.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestSlogHandler_IDsAreInsideAnOpenGroup(t *testing.T) {
	tel, _ := initRecording(t)
	ctx, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	defer span.End()
	var out bytes.Buffer
	logger := slog.New(telemetry.SlogHandler(slog.NewJSONHandler(&out, nil)))

	logger.WithGroup("g").InfoContext(ctx, "message")

	var line map[string]any
	require.NoError(t, json.Unmarshal(out.Bytes(), &line))
	traceID, _ := telemetry.TraceIDs(ctx)
	group, ok := line["g"].(map[string]any)
	require.True(t, ok, out.String())
	assert.Equal(t, traceID, group["trace_id"])
}

//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestSlogHandler_NoIDsWithoutASpan(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(telemetry.SlogHandler(slog.NewJSONHandler(&out, nil)))

	logger.InfoContext(t.Context(), "message")

	var line map[string]any
	require.NoError(t, json.Unmarshal(out.Bytes(), &line))
	assert.NotContains(t, line, "trace_id")
	assert.NotContains(t, line, "span_id")
}

type capturedRecords struct {
	slog.Handler
	records []slog.Record
}

func (h *capturedRecords) Handle(_ context.Context, record slog.Record) error {
	h.records = append(h.records, record)
	return nil
}

func attrsOf(record slog.Record) map[string]string {
	attrs := map[string]string{}
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.String()
		return true
	})
	return attrs
}

// A record with many attributes can have room left in its storage. Two handlers that add ids to the same record, for
// two contexts, must not write into the same storage.
//
//nolint:paralleltest // Init sets the global tracer provider and propagator.
func TestSlogHandler_DoesNotShareTheStorageOfARecordWithAnotherHandler(t *testing.T) {
	tel, _ := initRecording(t)
	tracer := tel.TracerProvider().Tracer("test")
	ctxA, spanA := tracer.Start(t.Context(), "a")
	defer spanA.End()
	ctxB, spanB := tracer.Start(t.Context(), "b")
	defer spanB.End()
	traceA, _ := telemetry.TraceIDs(ctxA)
	traceB, _ := telemetry.TraceIDs(ctxB)

	for attrCount := 6; attrCount <= 16; attrCount++ {
		record := slog.NewRecord(time.Time{}, slog.LevelInfo, "message", 0)
		for i := range attrCount {
			record.AddAttrs(slog.Int("k"+string(rune('a'+i)), i))
		}
		first, second := &capturedRecords{}, &capturedRecords{}

		require.NoError(t, telemetry.SlogHandler(first).Handle(ctxA, record))
		require.NoError(t, telemetry.SlogHandler(second).Handle(ctxB, record))

		gotFirst, gotSecond := attrsOf(first.records[0]), attrsOf(second.records[0])
		assert.Equal(t, traceA, gotFirst["trace_id"], attrCount)
		assert.Equal(t, traceB, gotSecond["trace_id"], attrCount)
		assert.NotContains(t, gotSecond, "!BUG", attrCount)
		assert.Len(t, gotSecond, attrCount+2, attrCount)
		assert.Len(t, attrsOf(record), attrCount, "the record of the caller is not changed")
	}
}
