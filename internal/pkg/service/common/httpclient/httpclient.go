// Package httpclient provide HTTP client for API calls with support for telemetry and logging.
package httpclient

import (
	"context"
	"io"

	"github.com/keboola/keboola-sdk-go/v2/pkg/client"
	"github.com/keboola/keboola-sdk-go/v2/pkg/client/trace"
	"github.com/keboola/keboola-sdk-go/v2/pkg/client/trace/otel"
	"go.opentelemetry.io/contrib/propagators/b3"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

type Config struct {
	userAgent   string
	telemetry   telemetry.Telemetry
	debugWriter io.Writer
	dumpWriter  io.Writer
	forcedHTTP2 bool
}

type Option func(c *Config)

func WithUserAgent(v string) Option {
	return func(c *Config) {
		c.userAgent = v
	}
}

func WithTelemetry(v telemetry.Telemetry) Option {
	return func(c *Config) {
		c.telemetry = v
	}
}

func WithDebugOutput(w io.Writer) Option {
	return func(c *Config) {
		c.debugWriter = w
	}
}

func WithDumpOutput(w io.Writer) Option {
	return func(c *Config) {
		c.dumpWriter = w
	}
}

func WithoutForcedHTTP2() Option {
	return func(c *Config) {
		c.forcedHTTP2 = false
	}
}

func New(opts ...Option) client.Client {
	// Apply options
	conf := Config{userAgent: "keboola-sdk-go-client", forcedHTTP2: true}
	for _, o := range opts {
		o(&conf)
	}

	// Create client
	cl := client.New().
		WithUserAgent(conf.userAgent)

	if conf.forcedHTTP2 {
		cl = cl.WithTransport(client.HTTP2Transport())
	} else {
		cl = cl.WithTransport(client.DefaultTransport())
	}

	// Enable telemetry
	if conf.telemetry != nil {
		cl = cl.WithTelemetry(
			conf.telemetry.TracerProvider(),
			conf.telemetry.MeterProvider(),
			otel.WithRedactedHeaders("X-StorageAPI-Token", "X-KBC-ManageApiToken", "X-Kubernetes-Authorization"),
			otel.WithPropagators(
				// B3 is kept for callees that still read only B3.
				validSpanContextOnly{propagation.NewCompositeTextMapPropagator(
					propagation.TraceContext{},
					b3.New(b3.WithInjectEncoding(b3.B3MultipleHeader)),
				)},
			),
		)
	}

	// Log each HTTP client request/response as debug message
	if conf.debugWriter != nil {
		cl = cl.AndTrace(trace.LogTracer(conf.debugWriter))
	}

	// Dump each HTTP client request/response body
	if conf.dumpWriter != nil {
		cl = cl.AndTrace(trace.DumpTracer(conf.dumpWriter))
	}

	return cl
}

// validSpanContextOnly injects nothing for a request without a valid span context: the B3 propagator would otherwise
// send "X-B3-Sampled: 0" alone, which asks the callee not to trace the request.
type validSpanContextOnly struct {
	propagation.TextMapPropagator
}

func (p validSpanContextOnly) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if oteltrace.SpanContextFromContext(ctx).IsValid() {
		p.TextMapPropagator.Inject(ctx, carrier)
	}
}
