package httpclient

import (
	"go.opentelemetry.io/contrib/propagators/b3"
	"go.opentelemetry.io/otel/propagation"
)

// propagator injects W3C tracecontext and B3 headers into outgoing requests.
// B3 is kept for callees that still read only B3.
// TraceContext is last: Extract is last-wins and B3 carries no tracestate.
func propagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(
		b3.New(b3.WithInjectEncoding(b3.B3MultipleHeader)),
		propagation.TraceContext{},
	)
}
