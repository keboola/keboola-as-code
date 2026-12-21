package telemetry_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	telemetry "github.com/keboola/go-opentelemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Init has no Output comment on purpose: it is compiled, but not run, because it would connect to a collector.
func ExampleInit() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tel, err := telemetry.Init(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	// Shutdown ignores the cancellation of ctx, so the last spans are still sent after SIGTERM.
	defer func() { _ = tel.Shutdown(ctx) }()

	tracer := otel.Tracer("my-service")
	_, span := tracer.Start(ctx, "startup")
	span.End()
}

func ExampleEnd() {
	exporter := tracetest.NewInMemoryExporter()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter)).Tracer("my-service")

	load := func(ctx context.Context) (err error) {
		_, span := tracer.Start(ctx, "load")
		defer telemetry.End(span, &err)

		return errors.New("boom")
	}
	_ = load(context.Background())

	status := exporter.GetSpans()[0].Status
	fmt.Println(status.Code, status.Description)
	// Output: Error boom
}

func ExampleTraceIDs() {
	tracer := sdktrace.NewTracerProvider().Tracer("my-service")
	ctx, span := tracer.Start(context.Background(), "request")
	defer span.End()

	traceID, spanID := telemetry.TraceIDs(ctx)
	fmt.Println(len(traceID), len(spanID))
	// Output: 32 16
}

// MeterProvider has no Output comment on purpose: it is compiled, but not run, because Init would connect to a
// collector.
func ExampleTelemetry_MeterProvider() {
	ctx := context.Background()
	tel, err := telemetry.Init(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	defer func() { _ = tel.Shutdown(ctx) }()

	counter, err := tel.MeterProvider().Meter("my-service").Int64Counter("jobs.done")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	counter.Add(ctx, 1)
}

// StartUnit has no Output comment on purpose: it is compiled, but not run, because it uses the global provider.
func ExampleStartUnit() {
	process := func(ctx context.Context) (err error) {
		ctx, end := telemetry.StartUnit(ctx, "process job")
		defer end(&err)

		return doWork(ctx)
	}
	_ = process(context.Background())
}

func doWork(context.Context) error { return nil }

// requestFields copies the attributes that the context carries onto every span, when the span starts.
type requestFields struct {
	attributes func(context.Context) []attribute.KeyValue
}

func (p requestFields) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	span.SetAttributes(p.attributes(ctx)...)
}

func (requestFields) OnEnd(sdktrace.ReadOnlySpan)      {}
func (requestFields) Shutdown(context.Context) error   { return nil }
func (requestFields) ForceFlush(context.Context) error { return nil }

// WithSpanProcessor has no Output comment on purpose: it is compiled, but not run, because Init would connect to a
// collector.
func ExampleWithSpanProcessor() {
	fields := requestFields{attributes: func(ctx context.Context) []attribute.KeyValue {
		// Read the attributes of your own context here. Return nil when ctx has none.
		return nil
	}}

	tel, err := telemetry.Init(context.Background(), telemetry.WithSpanProcessor(fields))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	defer func() { _ = tel.Shutdown(context.Background()) }()
}

func ExampleSlogHandler() {
	var out bytes.Buffer
	logger := slog.New(telemetry.SlogHandler(slog.NewTextHandler(&out, nil)))

	tracer := sdktrace.NewTracerProvider().Tracer("my-service")
	ctx, span := tracer.Start(context.Background(), "request")
	defer span.End()
	logger.InfoContext(ctx, "request done")

	traceID, _ := telemetry.TraceIDs(ctx)
	fmt.Println(bytes.Contains(out.Bytes(), []byte("trace_id="+traceID)))
	// Output: true
}
