package httpclient

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func TestPropagator_ExtractKeepsTraceState(t *testing.T) {
	t.Parallel()

	h := http.Header{}
	h.Set("Traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	h.Set("Tracestate", "dd=s:2")
	h.Set("X-B3-Traceid", "0af7651916cd43dd8448eb211c80319c")
	h.Set("X-B3-Spanid", "b7ad6b7169203331")
	h.Set("X-B3-Sampled", "1")

	ctx := propagator().Extract(t.Context(), propagation.HeaderCarrier(h))

	sc := trace.SpanContextFromContext(ctx)
	require.True(t, sc.IsValid())
	assert.Equal(t, "dd=s:2", sc.TraceState().String())
}
