// Package telemetry sets up OpenTelemetry tracing and metrics for Keboola Go services.
package telemetry

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

const (
	shutdownTimeout = 5 * time.Second
	// valueNone is the value of the OTEL_* variables that switches a signal or a propagator off.
	valueNone = "none"
)

var errShutdownTimeout = errors.New("telemetry shutdown timed out")

// Telemetry owns the tracer provider and the meter provider built by Init.
type Telemetry struct {
	tracerProvider  trace.TracerProvider
	meterProvider   metric.MeterProvider
	shutdownTraces  func(ctx context.Context) error
	shutdownMetrics func(ctx context.Context) error
}

// Option changes how Init builds the SDK.
type Option func(*config)

type config struct {
	exporter     sdktrace.SpanExporter
	processors   []sdktrace.SpanProcessor
	metricReader sdkmetric.Reader
}

// WithExporter replaces the OTLP exporter. Spans are exported synchronously when they end.
func WithExporter(exporter sdktrace.SpanExporter) Option {
	return func(c *config) { c.exporter = exporter }
}

// WithSpanProcessor registers a processor that runs before the exporter for every span.
func WithSpanProcessor(processor sdktrace.SpanProcessor) Option {
	return func(c *config) { c.processors = append(c.processors, processor) }
}

// WithMetricReader replaces the OTLP metrics exporter and its periodic reader.
func WithMetricReader(reader sdkmetric.Reader) Option {
	return func(c *config) { c.metricReader = reader }
}

// Init builds the tracer provider and the meter provider from the OTEL_* environment, with the package defaults,
// and sets the global tracer provider, meter provider and propagator. The meter provider also collects the Go
// runtime metrics. With OTEL_SDK_DISABLED=true no span or metric is made, but the propagator is still set.
func Init(ctx context.Context, opts ...Option) (*Telemetry, error) {
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}

	logger := newLogger()
	setErrorHandler(logger)

	propagator, unknown, defaulted := newPropagator(os.Getenv("OTEL_PROPAGATORS"))
	warnAboutPropagators(logger, unknown, defaulted)
	otel.SetTextMapPropagator(propagator)

	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return disabled(), nil
	}

	res, err := resource.Merge(resource.Default(), resource.Environment())
	if err != nil {
		return nil, err
	}

	meterProvider, shutdownMetrics, err := newMeterProvider(ctx, logger, cfg, res)
	if err != nil {
		return nil, err
	}
	tracerProvider, shutdownTraces, err := newTracerProvider(ctx, cfg, res)
	if err != nil {
		_ = shutdownMetrics(ctx)
		return nil, err
	}
	otel.SetMeterProvider(meterProvider)
	otel.SetTracerProvider(tracerProvider)

	return &Telemetry{
		tracerProvider:  tracerProvider,
		meterProvider:   meterProvider,
		shutdownTraces:  shutdownTraces,
		shutdownMetrics: shutdownMetrics,
	}, nil
}

func disabled() *Telemetry {
	tracerProvider := tracenoop.NewTracerProvider()
	meterProvider := metricnoop.NewMeterProvider()
	otel.SetTracerProvider(tracerProvider)
	otel.SetMeterProvider(meterProvider)

	return &Telemetry{
		tracerProvider:  tracerProvider,
		meterProvider:   meterProvider,
		shutdownTraces:  func(context.Context) error { return nil },
		shutdownMetrics: func(context.Context) error { return nil },
	}
}

func newTracerProvider(
	ctx context.Context,
	cfg config,
	res *resource.Resource,
) (trace.TracerProvider, func(context.Context) error, error) {
	providerOpts := []sdktrace.TracerProviderOption{sdktrace.WithResource(res)}
	redact := redactionEnabled(os.Getenv("KBC_OTEL_REDACTION"))
	if cfg.exporter == nil {
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}))
		if err != nil {
			return nil, nil, err
		}
		providerOpts = append(providerOpts, sdktrace.WithBatcher(guardedExporter{SpanExporter: exporter, redact: redact}))
	} else {
		providerOpts = append(providerOpts, sdktrace.WithSyncer(guardedExporter{SpanExporter: cfg.exporter, redact: redact}))
	}
	for _, processor := range cfg.processors {
		providerOpts = append(providerOpts, sdktrace.WithSpanProcessor(processor))
	}
	if os.Getenv("OTEL_TRACES_SAMPLER") == "" {
		providerOpts = append(providerOpts, sdktrace.WithSampler(sdktrace.AlwaysSample()))
	}

	provider := sdktrace.NewTracerProvider(providerOpts...)

	return rootClientProvider{provider}, provider.Shutdown, nil
}

// TracerProvider returns the provider that Init set as the global one.
func (t *Telemetry) TracerProvider() trace.TracerProvider {
	return t.tracerProvider
}

// MeterProvider returns the provider that Init set as the global one. Its metrics are sent over OTLP together with
// the Go runtime metrics.
func (t *Telemetry) MeterProvider() metric.MeterProvider {
	return t.meterProvider
}

// Shutdown flushes and stops the exporters of traces and metrics at the same time, so that a trace endpoint that does
// not answer cannot use up the time of the metrics. It ignores the cancellation of ctx, and it is bounded to five
// seconds when ctx has no deadline, or its deadline has already passed.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	ctx, cancel := shutdownContext(ctx)
	defer cancel()

	var traceErr error
	var done sync.WaitGroup
	done.Go(func() { traceErr = t.shutdownTraces(ctx) })
	metricErr := t.shutdownMetrics(ctx)
	done.Wait()

	return errors.Join(traceErr, metricErr)
}

func shutdownContext(ctx context.Context) (context.Context, context.CancelFunc) {
	detached := context.WithoutCancel(ctx)
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) > 0 {
		return context.WithDeadlineCause(detached, deadline, errShutdownTimeout)
	}
	return context.WithTimeoutCause(detached, shutdownTimeout, errShutdownTimeout)
}
