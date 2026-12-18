package transport

import (
	"net/http"

	"go.opentelemetry.io/otel/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
)

// spanAttributes adds the attributes of the context, see ctxattr, to the client span of the request.
type spanAttributes struct {
	base http.RoundTripper
}

func (t spanAttributes) RoundTrip(req *http.Request) (*http.Response, error) {
	if attrs := ctxattr.Attributes(req.Context()).ToSlice(); len(attrs) > 0 {
		trace.SpanFromContext(req.Context()).SetAttributes(attrs...)
	}
	return t.base.RoundTrip(req)
}
