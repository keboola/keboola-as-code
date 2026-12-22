# go-opentelemetry

OpenTelemetry setup for Keboola Go services. One call, `Init`, builds the tracer provider and the meter provider from
the standard `OTEL_*` environment variables, with defaults that match the rest of the platform, and sets the global
providers and propagator. The meter provider also sends the Go runtime metrics.

The module has its own `go.mod` and does not import any other Keboola package. It depends only on the standard library,
OpenTelemetry (core, SDK, OTLP exporters, B3, Go runtime metrics) and `otelhttp`.

## Install

```sh
go get github.com/keboola/go-opentelemetry
```

```go
import telemetry "github.com/keboola/go-opentelemetry"
```

## Start and stop

Call `Init` once in `main`, and `Shutdown` before the process exits.

```go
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
```

`Shutdown` flushes the span queue and collects and sends the metrics one last time. It is bounded to 5 seconds when
`ctx` has no deadline, or when its deadline has already passed, for example after a job timed out.

### Environment

The environment wins over every default.

Values are matched without regard to case. `OTEL_TRACES_EXPORTER`, `OTEL_LOGS_EXPORTER` and `OTEL_EXPORTER_OTLP_PROTOCOL` are not read: traces always go out over
OTLP/HTTP with protobuf.

| Variable | Default | Notes |
|---|---|---|
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | | The resource. No process or host detector is used. |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TIMEOUT`, ... | the SDK defaults | OTLP over HTTP with protobuf. Export retries are off. |
| `OTEL_PROPAGATORS` | `b3multi,tracecontext` | Also `b3` and `none`. `tracecontext` is always applied last, so `tracestate` is kept. A name that is not supported, such as `baggage` or `datadog`, is skipped with one warning. When no name is supported, the default is used. B3 headers are sent only for a valid span. |
| `OTEL_TRACES_SAMPLER` | `always_on` | |
| `OTEL_SDK_DISABLED` | `false` | With `true` no span or metric is made, but the propagator is still set. |
| `OTEL_METRICS_EXPORTER` | `otlp` | Or `none`. Any other value, such as `prometheus`, is reported in one warning and handled as `none`: no metrics are sent. |
| `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | 60 s, cumulative | The SDK defaults. |

`Init` writes the warning above, and every error that the SDK hands to the OTel error handler later, such as a failed
export, to stderr as one JSON line each, for example
`{"time":"...","level":"ERROR","msg":"opentelemetry error","error":"..."}`. The diagnostic messages that the SDK writes
through the global logr logger, for example for a bad `OTEL_EXPORTER_OTLP_HEADERS`, stay plain text on stderr. Call
`otel.SetLogger` with a logr logger of your own before `Init` to change that.

## Record an error

`End` ends the span. When `*err` is not nil, it first records the error with its stack trace and sets the status to
ERROR. The stack is the one the error carries in `%+v`, or else the stack of the `End` call.

```go
load := func(ctx context.Context) (err error) {
	_, span := tracer.Start(ctx, "load")
	defer telemetry.End(span, &err)

	return errors.New("boom")
}
```

## Units of work

`StartUnit` starts the root span of one unit of a worker, a loop or a CronJob. The span never gets `ctx` as parent, so
the context of a long-lived loop does not become the parent of every unit. The function it returns ends the span like
`End`. When the unit panics, the span gets the error `panic: ...` with the stack, and the panic goes on.

```go
process := func(ctx context.Context) (err error) {
	ctx, end := telemetry.StartUnit(ctx, "process job")
	defer end(&err)

	return doWork(ctx)
}
```

For a consumer of messages, pass `trace.WithSpanKind(trace.SpanKindConsumer)`.

## Trace ids in logs

`SlogHandler` wraps a `slog.Handler`. It adds `trace_id` and `span_id` to every record whose context has a valid span.
Use the calls that take a context.

```go
logger := slog.New(telemetry.SlogHandler(slog.NewJSONHandler(os.Stdout, nil)))
logger.InfoContext(ctx, "request done")
```

slog puts the attributes of a record in the open group, so after `logger.WithGroup("g")` they are in `g`.

`TraceIDs` returns the ids for any other logger. Both are empty when `ctx` has no valid span.

```go
traceID, spanID := telemetry.TraceIDs(ctx)
logger.Info("request done", "trace_id", traceID, "span_id", spanID)
```

Read the ids when the log line is written, from the context at that point. Do not copy them into the logger, or into
the attributes of the context, when a span starts: a span that a library or `StartUnit` makes does not pass through
your code, so the copied ids stay the ones of the outer span.

## Fields of the request on every span

To put the fields of a request, such as a request id, on every span, register a span processor with
`WithSpanProcessor`. It copies the attributes that the context carries onto the span when the span starts. It reaches
every span of the SDK: the ones that your code starts, the ones from the global provider that libraries use, and the
ones of `StartUnit`. The module has no helper for it, because the context attributes are the ones of your own code.

```go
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
```

```go
fields := requestFields{attributes: func(ctx context.Context) []attribute.KeyValue {
	// Read the attributes of your own context here. Return nil when ctx has none.
	return nil
}}

tel, err := telemetry.Init(context.Background(), telemetry.WithSpanProcessor(fields))
```

## HTTP server and client

Call these after `Init`. They take the global providers and propagator. They make no HTTP metrics, because the
platform collector takes only the Go runtime metrics.

`telhttp.Handler` makes the SERVER span of a request. It continues the trace of the incoming headers. For an
`http.ServeMux` the span is named after the pattern, for example `GET /items/{id}`. The mux must be the handler that
`Handler` wraps, or a mux in front of `Handler`. A middleware between `Handler` and the mux that copies the request hides
the pattern: call `SetRoute` in that case.

```go
handler := telhttp.Handler(mux, telhttp.WithExcludedPaths("/health-check"))
```

- `WithExcludedPaths` makes no span for the exact paths.
- `WithPublicEndpoint` is for a service that takes requests from the internet. A trace id from the caller is not
  trusted: the span is a new root and links to the span of the caller. With `OTEL_SDK_DISABLED=true` there is no span,
  and the ids of the caller are dropped.
- A panic of the handler sets the status ERROR, and the panic goes on.

For another router, call `telhttp.SetRoute` after the routing. It names the SERVER span `METHOD route` and sets
`http.route`, also when a middleware between `Handler` and the router started a span of its own.

```go
telhttp.SetRoute(r.Context(), "/items/{id}")
```

`telhttp.Transport` makes a CLIENT span for every request and sends the trace headers. A request without a parent span
makes no span and sends no headers. It has the type of `rest.Config.WrapTransport` of client-go.

Trace headers that a request already has, such as those of a forwarded request, do not leave: `traceparent`,
`tracestate`, `b3` and `x-b3-*`. With `OTEL_PROPAGATORS=none` the headers of the request stay as they are. Headers of
other tracing systems, such as `x-datadog-*`, always stay.

```go
client := &http.Client{Transport: telhttp.Transport(nil)}
```

### Rules that every CLIENT span follows

- A CLIENT span without a parent span is never made. This holds for the global provider and for `Init`'s provider, so
  libraries that use the global provider follow it too. Such a span would be a root span of a trace that has no server
  side.
- `url.full`, `http.url` and `url.original` of a CLIENT span are cut to `scheme://host:port`. `url.path`, `url.query`,
  `url.fragment` and `http.target` are removed.
- A SERVER, INTERNAL or CONSUMER span holds the URL of a request that the service received. Its `url.full`,
  `http.url`, `url.original`, `url.query` and `http.target` keep the path, and lose user info and the value of every
  secret query key (`token`, `code`, `state`, `sig`, `password`, `assertion`, `ticket`, `*key`, `*session` and similar).
  The names follow the PHP [opentelemetry-bundle](https://github.com/keboola/opentelemetry-bundle). A relative URL in a
  value, such as `rd=%2Fapp%3Ftoken%3Dx`, loses the values of its own secret keys. A value is followed down 3 steps;
  each nested query and each extra `=` in a chain is one step; deeper parts stay as they are. Each step decodes the
  rest of the value once more, so a URL that is encoded more times than the steps are is not looked into. A key is split
  at `?`, and a word before a `?` counts as a key, unless the value starts with `/`. The text rule stops at a space or a
  quote, so the end of a secret that holds one can stay when the inner URL is not encoded on its own level.
  `RedactURL(url)` and `RedactQuery(query)` apply the same rule to a URL string and to a query string, for example for
  an access log line.
- In the name, the status description, the events, the links and every other string value of a span, a URL is cut to
  `scheme://host:port`. A URL in quotes, as Go prints the URL of a failed request, ends at the closing quote. Known
  limit: a quoted URL that holds a bare quote character ends at that quote, and the text after it is not cut.
- Known limits of the redaction:
  - User info of a URL without a scheme, such as `//user:pw@host`, stays.
  - A key is not split at `.`, a space or `+`, so `pass.word`, `auth.code` and `session.id` are not secret keys.
  - `;` does not separate query pairs, so in `a=1;token=x` the only key is `a`.
- `KBC_OTEL_REDACTION=off` (also `false`, `0`, `no`) switches the redaction off. Any other value keeps it on.

## Metrics

`Init` starts the Go runtime metrics (`go.goroutine.count`, `go.memory.used`, `go.memory.allocated`,
`go.memory.allocations`, `go.memory.gc.goal`, `go.processor.limit`, `go.config.gogc`, and `go.memory.limit` when a
memory limit is set). `go.schedule.duration` is never sent: its histogram has 163 buckets, more than some backends take.

`MeterProvider` returns the provider for the metrics of the service. It is also the global one, so a library that
records metrics through the global meter, for example the instrumentation of pgx or gRPC, sends them too. The platform
collector takes only the Go runtime metrics for now. Keep application metrics on your existing exporter: a metric
made here, or by such a library, is dropped without an error.

```go
counter, err := tel.MeterProvider().Meter("my-service").Int64Counter("jobs.done")
if err != nil {
	return err
}
counter.Add(ctx, 1)
```

## Test

`teltest.NewRecorder` calls `Init` with an in-memory exporter and an in-memory metric reader, so a test sees the spans
that were ended, and `Metrics` and `Metric` collect the metrics when called. It restores the global providers and
propagator when the test ends. Tests that use it must not run in parallel, because `Init` sets
global state. It ignores `OTEL_SDK_DISABLED`, `OTEL_TRACES_SAMPLER`, `OTEL_PROPAGATORS`, `OTEL_METRICS_EXPORTER` and
`KBC_OTEL_REDACTION` of the test process.

`NewRecorder` takes the options of `Init`, for example `telemetry.WithSpanProcessor`, to test the span processor of a
service. `WithExporter` and `WithMetricReader` have no effect, because the recorder reads from its own.

OpenTelemetry binds a tracer that was taken from the global provider before the first `Init`, for example in a package
variable, to the provider of that first `Init` for good. In a test, take the tracer when the code runs, or from the
returned `Telemetry`.

```go
func TestLoad(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)

	_, span := tel.TracerProvider().Tracer("my-service").Start(t.Context(), "load")
	err := errors.New("boom")
	telemetry.End(span, &err)

	spans := recorder.ByName("load")
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Error, spans[0].Status().Code)
}

func TestJobsDone(t *testing.T) {
	tel, recorder := teltest.NewRecorder(t)

	counter, err := tel.MeterProvider().Meter("my-service").Int64Counter("jobs.done")
	require.NoError(t, err)
	counter.Add(t.Context(), 2)

	metric, ok := recorder.Metric("jobs.done")
	require.True(t, ok)
	sum, ok := metric.Data.(metricdata.Sum[int64])
	require.True(t, ok)
	assert.Equal(t, int64(2), sum.DataPoints[0].Value)
}
```

## Test an export

`teltest.NewReceiver` is an OTLP/HTTP collector for a test. `Env` gives the variables that point `Init` to it, so a
test sees what the real exporters send, as the collector would. `Env` also resets the sampler and the propagators and
sets the endpoint of each signal, so the variables of the test process do not send the telemetry elsewhere. `Spans`
and `Metrics` return what arrived. The exporters send when `Shutdown` runs.

```go
receiver := teltest.NewReceiver(t)
for _, entry := range receiver.Env() {
	name, value, _ := strings.Cut(entry, "=")
	t.Setenv(name, value)
}
tel, err := telemetry.Init(t.Context())
require.NoError(t, err)

handler.ServeHTTP(httptest.NewRecorder(), req)
require.NoError(t, tel.Shutdown(t.Context()))

assert.Len(t, receiver.Spans(), 1)
```

## Other libraries

The module does not wrap them, so it does not depend on them. Add the instrumentation in the service. These versions
need OpenTelemetry 1.48 or older, so they work with this module. The code of this table is not compiled here.

| Library | Package | How |
|---|---|---|
| pgx | `github.com/exaring/otelpgx` v0.11.1 | `cfg.ConnConfig.Tracer = otelpgx.NewTracer()` before `pgxpool.NewWithConfig` |
| gRPC | `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc` v0.73.0 | `grpc.WithStatsHandler(otelgrpc.NewClientHandler())` and `grpc.StatsHandler(otelgrpc.NewServerHandler())` |
| Redis | `github.com/redis/go-redis/extra/redisotel/v9` v9.24.1 | `redisotel.InstrumentTracing(client)` |
| zap | | Add `trace_id` and `span_id` from `telemetry.TraceIDs(ctx)` to the fields. |
| logr | | The same, in the `logr.Logger` that your code makes from the context. |

## Examples in this file

The code above is copied from `example_test.go`, `telhttp/example_test.go` and `teltest/example_test.go`, which CI
compiles, except the `logger.Info` line and the table of other libraries, which depend on your code. `ExampleEnd`,
`ExampleTraceIDs` and `ExampleSlogHandler` also run and check their output. The other examples are only compiled,
because they would connect to a collector or a server. `TestLoad`, `TestJobsDone` and `TestExport` in
`teltest/example_test.go` run.
