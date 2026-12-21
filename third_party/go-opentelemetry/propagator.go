package telemetry

import (
	"context"
	"strings"

	"go.opentelemetry.io/contrib/propagators/b3"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const defaultPropagators = "b3multi,tracecontext"

// newPropagator maps the names of OTEL_PROPAGATORS to propagators. TraceContext always goes last: the composite
// propagator runs every Extract in order and the last valid one wins, and only TraceContext reads `tracestate`.
//
// A name that it does not know is skipped and returned, because the value comes from an environment that many services
// share. When it knows none of the names, it uses the default, so that the traces stay connected, and it says so in
// its last result. `none` is a known name.
func newPropagator(names string) (propagator propagation.TextMapPropagator, unknown []string, defaulted bool) {
	if strings.TrimSpace(names) == "" {
		names = defaultPropagators
	}

	propagators, unknown, known := parsePropagators(names)
	if known == 0 && len(unknown) > 0 {
		propagators, _, _ = parsePropagators(defaultPropagators)
		defaulted = true
	}

	return propagation.NewCompositeTextMapPropagator(propagators...), unknown, defaulted
}

func parsePropagators(names string) (propagators []propagation.TextMapPropagator, unknown []string, known int) {
	traceContext := false
	for name := range strings.SplitSeq(names, ",") {
		name = strings.TrimSpace(name)
		switch strings.ToLower(name) {
		case "":
		case "tracecontext":
			known++
			traceContext = true
		case "b3":
			known++
			propagators = append(propagators, validSpanOnly{b3.New(b3.WithInjectEncoding(b3.B3SingleHeader))})
		case "b3multi":
			known++
			propagators = append(propagators, validSpanOnly{b3.New(b3.WithInjectEncoding(b3.B3MultipleHeader))})
		case valueNone:
			known++
		default:
			unknown = append(unknown, name)
		}
	}
	if traceContext {
		propagators = append(propagators, propagation.TraceContext{})
	}

	return propagators, unknown, known
}

// validSpanOnly injects nothing when ctx has no valid span. B3 would otherwise send `X-B3-Sampled: 0` (or `b3: 0`),
// which a receiver can read as "do not sample".
type validSpanOnly struct {
	propagation.TextMapPropagator
}

func (p validSpanOnly) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return
	}
	p.TextMapPropagator.Inject(ctx, carrier)
}
