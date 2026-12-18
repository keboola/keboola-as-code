package proxy

import (
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
)

// traceIDsInLogs adds the ids of the server span to the logs of the request, the logger writes the context attributes.
func traceIDsInLogs() middleware.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			ctx := req.Context()
			if spanCtx := trace.SpanContextFromContext(ctx); spanCtx.IsValid() {
				ctx = ctxattr.ContextWith(
					ctx,
					attribute.String("trace_id", spanCtx.TraceID().String()),
					attribute.String("span_id", spanCtx.SpanID().String()),
				)
			}
			next.ServeHTTP(w, req.WithContext(ctx))
		})
	}
}
