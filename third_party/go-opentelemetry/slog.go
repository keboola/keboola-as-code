package telemetry

import (
	"context"
	"log/slog"
)

// SlogHandler adds the attributes trace_id and span_id to every record whose context has a valid span. They are the
// hex ids of TraceIDs. It works for the calls that take a context, such as logger.InfoContext(ctx, ...). slog adds
// the attributes of a record to the open group, so after logger.WithGroup they are in that group.
func SlogHandler(h slog.Handler) slog.Handler {
	return slogHandler{h}
}

type slogHandler struct {
	slog.Handler
}

func (h slogHandler) Handle(ctx context.Context, record slog.Record) error {
	if traceID, spanID := TraceIDs(ctx); traceID != "" {
		record = record.Clone()
		record.AddAttrs(slog.String("trace_id", traceID), slog.String("span_id", spanID))
	}

	return h.Handler.Handle(ctx, record)
}

func (h slogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return slogHandler{h.Handler.WithAttrs(attrs)}
}

func (h slogHandler) WithGroup(name string) slog.Handler {
	return slogHandler{h.Handler.WithGroup(name)}
}
