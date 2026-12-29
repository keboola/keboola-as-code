package telemetry

import (
	"runtime"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"
	"go.opentelemetry.io/otel/trace"
)

type stackTracer interface {
	StackTrace() []uintptr
}

type Span interface {
	End(errPtr *error, opts ...trace.SpanEndOption)
	SetAttributes(kv ...attribute.KeyValue)
}

type span struct {
	span trace.Span
}

func (s *span) SetAttributes(kv ...attribute.KeyValue) {
	s.span.SetAttributes(kv...)
}

func (s *span) End(errPtr *error, opts ...trace.SpanEndOption) {
	if errPtr != nil {
		err := *errPtr
		if err != nil {
			s.span.RecordError(err, errorEventOptions(err)...)
			s.span.SetStatus(codes.Error, err.Error())
		} else {
			s.span.SetStatus(codes.Ok, "")
		}
	}
	s.span.End(opts...)
}

// errorEventOptions returns the stack trace of the error for the exception event.
// An error without its own stack gets the stack of the End call: Datadog Error Tracking ignores an error without a stack.
func errorEventOptions(err error) []trace.EventOption {
	stack := ""
	if v, ok := err.(stackTracer); ok { //nolint:errorlint // the stack of this error only, not of a wrapped one
		stack = formatStackTrace(v.StackTrace())
	}
	if stack == "" {
		stack = formatStackTrace(endCallStack())
	}
	return []trace.EventOption{trace.WithAttributes(semconv.ExceptionStacktrace(stack))}
}

// endCallStack returns the stack of the function that ended the span.
func endCallStack() []uintptr {
	const depth = 20
	const skip = 4 // runtime.Callers, endCallStack, errorEventOptions, span.End
	pcs := make([]uintptr, depth)
	return pcs[:runtime.Callers(skip, pcs)]
}

func formatStackTrace(pcs []uintptr) string {
	if len(pcs) == 0 {
		return ""
	}
	var b strings.Builder
	frames := runtime.CallersFrames(pcs)
	for first := true; ; first = false {
		frame, more := frames.Next()
		if !first {
			b.WriteByte('\n')
		}
		b.WriteString(frame.Function)
		b.WriteString("\n\t")
		b.WriteString(frame.File)
		b.WriteByte(':')
		b.WriteString(strconv.Itoa(frame.Line))
		if !more {
			break
		}
	}
	return b.String()
}
