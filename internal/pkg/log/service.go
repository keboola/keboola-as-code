// nolint:forbidigo // allow usage of the "zap" package
package log

import (
	"io"

	"go.uber.org/zap/zapcore"
)

// Option configures a logger.
type Option func(*zapLogger)

// WithTraceIDs makes the logger add trace_id and span_id of the span in the context to every message.
func WithTraceIDs() Option {
	return func(l *zapLogger) { l.traceIDs = true }
}

// NewServiceLogger new production zapLogger for an API or worker node.
func NewServiceLogger(writer io.Writer, verbose bool, opts ...Option) Logger {
	cores := make([]zapcore.Core, 0, 1)

	// Log to the standard logger
	cores = append(cores, writerCore(writer, verbose))

	// Create zapLogger
	l := newLoggerFromZapCore(zapcore.NewTee(cores...))
	for _, opt := range opts {
		opt(l)
	}
	return l
}
