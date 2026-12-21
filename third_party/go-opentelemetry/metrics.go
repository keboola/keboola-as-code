package telemetry

import (
	"context"
	"log/slog"
	"os"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
)

// newMeterProvider builds the meter provider for OTEL_METRICS_EXPORTER: `otlp` (the default) or `none`. Any other value
// comes from an environment that many services share, so it does not stop the service: it is reported in one line and
// handled as `none`, because the package does not guess where the metrics should go.
//
// It starts the Go runtime metrics, but it does not register `runtime.NewProducer`. The producer adds
// `go.schedule.duration`, a histogram with 163 buckets, and the views of the SDK cannot change what a producer returns.
func newMeterProvider(
	ctx context.Context,
	logger *slog.Logger,
	cfg config,
	res *resource.Resource,
) (metric.MeterProvider, func(context.Context) error, error) {
	value := strings.TrimSpace(os.Getenv("OTEL_METRICS_EXPORTER"))
	exporter := strings.ToLower(value)
	if exporter != "" && exporter != "otlp" && exporter != valueNone {
		logger.Warn(
			"opentelemetry: unsupported value of OTEL_METRICS_EXPORTER, sending no metrics",
			slog.String("value", value),
			slog.String("fallback", valueNone),
		)
		exporter = valueNone
	}

	reader := cfg.metricReader
	if reader == nil {
		if exporter == valueNone {
			return metricnoop.NewMeterProvider(), func(context.Context) error { return nil }, nil
		}
		var err error
		if reader, err = newPeriodicReader(ctx); err != nil {
			return nil, nil, err
		}
	}

	provider := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(reader))
	if err := runtime.Start(runtime.WithMeterProvider(provider)); err != nil {
		_ = provider.Shutdown(ctx)
		return nil, nil, err
	}

	return provider, provider.Shutdown, nil
}

func newPeriodicReader(ctx context.Context) (sdkmetric.Reader, error) {
	exporter, err := otlpmetrichttp.New(
		ctx,
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{Enabled: false}),
	)
	if err != nil {
		return nil, err
	}

	return sdkmetric.NewPeriodicReader(exporter), nil
}
