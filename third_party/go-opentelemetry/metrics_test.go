package telemetry_test

import (
	"net/http"
	"runtime/debug"
	"testing"
	"time"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// runtimeMetricNames are the runtime metrics that every process sends. `go.memory.limit` comes on top of them when a
// memory limit is set (GOMEMLIMIT).
var runtimeMetricNames = []string{
	"go.goroutine.count",
	"go.memory.used",
	"go.memory.allocated",
	"go.memory.allocations",
	"go.memory.gc.goal",
	"go.processor.limit",
	"go.config.gogc",
}

func initWithMetricReader(t *testing.T) (*telemetry.Telemetry, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	tel, err := telemetry.Init(
		t.Context(),
		telemetry.WithExporter(tracetest.NewInMemoryExporter()),
		telemetry.WithMetricReader(reader),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tel.Shutdown(t.Context()) })

	return tel, reader
}

func collectedNames(t *testing.T, reader sdkmetric.Reader) map[string]metricdata.Metrics {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	metrics := map[string]metricdata.Metrics{}
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			metrics[m.Name] = m
		}
	}
	return metrics
}

//nolint:paralleltest // Init sets the global meter provider.
func TestInit_RuntimeMetricsAreOnByDefault(t *testing.T) {
	_, reader := initWithMetricReader(t)

	metrics := collectedNames(t, reader)

	for _, name := range runtimeMetricNames {
		assert.Contains(t, metrics, name)
	}
}

//nolint:paralleltest // Init sets the global meter provider, and the test sets the memory limit of the process.
func TestInit_RuntimeMetricsHaveMemoryLimitWhenSet(t *testing.T) {
	previous := debug.SetMemoryLimit(1 << 30)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })
	_, reader := initWithMetricReader(t)

	metrics := collectedNames(t, reader)

	assert.Contains(t, metrics, "go.memory.limit")
}

//nolint:paralleltest // Init sets the global meter provider.
func TestInit_NoRuntimeProducer_ScheduleDurationIsNeverSent(t *testing.T) {
	_, reader := initWithMetricReader(t)

	metrics := collectedNames(t, reader)

	assert.NotContains(t, metrics, "go.schedule.duration")
	assert.NotContains(t, metrics, "go.memory.gc.pause.duration")
}

//nolint:paralleltest // Init sets the global meter provider.
func TestInit_MeterProviderIsTheGlobalOne(t *testing.T) {
	tel, reader := initWithMetricReader(t)

	counter, err := tel.MeterProvider().Meter("test").Int64Counter("app.requests")
	require.NoError(t, err)
	counter.Add(t.Context(), 3)
	globalCounter, err := otel.Meter("test").Int64Counter("app.other")
	require.NoError(t, err)
	globalCounter.Add(t.Context(), 1)

	metrics := collectedNames(t, reader)
	require.Contains(t, metrics, "app.requests")
	require.Contains(t, metrics, "app.other")
	sum, ok := metrics["app.requests"].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assert.Equal(t, int64(3), sum.DataPoints[0].Value)
}

//nolint:paralleltest // Init sets the global tracer and meter providers.
func TestInit_MetricsExporterIsNotCaseSensitive(t *testing.T) {
	otlpReceiver(t, http.StatusOK)
	for _, value := range []string{"OTLP", " None "} {
		t.Setenv("OTEL_METRICS_EXPORTER", value)

		tel, err := telemetry.Init(t.Context(), telemetry.WithExporter(tracetest.NewInMemoryExporter()))

		require.NoError(t, err, value)
		require.NoError(t, tel.Shutdown(t.Context()), value)
	}
}

// A value in the shared environment that this package does not know must not stop the service. It sends no metrics
// then, because the package does not guess where they should go.
//
//nolint:paralleltest // captureStderr replaces os.Stderr of the process, and Init sets global state.
func TestInit_UnsupportedMetricsExporterIsWarnedAboutAndSendsNoMetrics(t *testing.T) {
	t.Setenv("OTEL_METRICS_EXPORTER", " Prometheus ")
	receiver := otlpReceiver(t, http.StatusOK)
	stderr := captureStderr(t)

	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "operation")
	span.End()
	counter, err := tel.MeterProvider().Meter("test").Int64Counter("app.requests")
	require.NoError(t, err)
	counter.Add(t.Context(), 1)
	require.NoError(t, tel.Shutdown(t.Context()))

	assert.Zero(t, receiver.count("/v1/metrics"))
	assert.Equal(t, 1, receiver.count("/v1/traces"), "traces are not affected")
	lines := jsonLines(t, stderr())
	require.Len(t, lines, 1)
	assert.Equal(t, "WARN", lines[0]["level"])
	assert.Equal(t, "Prometheus", lines[0]["value"])
	assert.Equal(t, "none", lines[0]["fallback"])
}

// The values that the package supports, and an empty one, are not reported.
//
//nolint:paralleltest // captureStderr replaces os.Stderr of the process, and Init sets global state.
func TestInit_SupportedMetricsExportersAreNotWarnedAbout(t *testing.T) {
	for _, value := range []string{"", "otlp", "none"} {
		t.Run("OTEL_METRICS_EXPORTER="+value, func(t *testing.T) {
			t.Setenv("OTEL_METRICS_EXPORTER", value)
			otlpReceiver(t, http.StatusOK)
			stderr := captureStderr(t)

			tel, err := telemetry.Init(t.Context())
			require.NoError(t, err)
			require.NoError(t, tel.Shutdown(t.Context()))

			assert.Empty(t, jsonLines(t, stderr()))
		})
	}
}

func TestInit_SDKDisabled_MeterProviderMakesNoMetrics(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	receiver := otlpReceiver(t, http.StatusOK)

	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)
	counter, err := tel.MeterProvider().Meter("test").Int64Counter("app.requests")
	require.NoError(t, err)
	counter.Add(t.Context(), 1)
	require.NoError(t, tel.Shutdown(t.Context()))

	assert.Zero(t, receiver.count("/v1/metrics"))
}

//nolint:paralleltest // Init sets the global tracer and meter providers.
func TestInit_ShutdownFlushesMetricsOverOTLPHTTP(t *testing.T) {
	receiver := otlpReceiver(t, http.StatusOK)
	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)

	require.NoError(t, tel.Shutdown(t.Context()))

	require.Equal(t, 1, receiver.count("/v1/metrics"))
	body := receiver.body("/v1/metrics")
	for _, name := range runtimeMetricNames {
		assert.Contains(t, body, name)
	}
	assert.NotContains(t, body, "go.schedule.duration")
}

func TestInit_MetricsExporterNone_SendsNoMetrics(t *testing.T) {
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	receiver := otlpReceiver(t, http.StatusOK)
	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)

	require.NoError(t, tel.Shutdown(t.Context()))

	assert.Zero(t, receiver.count("/v1/metrics"))
	assert.NotNil(t, tel.MeterProvider())
}

//nolint:paralleltest // Init sets the global tracer and meter providers.
func TestInit_MetricsExportIsNotRetried(t *testing.T) {
	receiver := otlpReceiver(t, http.StatusServiceUnavailable)
	tel, err := telemetry.Init(t.Context())
	require.NoError(t, err)

	start := time.Now()
	_ = tel.Shutdown(t.Context())

	assert.Equal(t, 1, receiver.count("/v1/metrics"))
	assert.Less(t, time.Since(start), 3*time.Second, "a retry would wait until the shutdown bound")
}
