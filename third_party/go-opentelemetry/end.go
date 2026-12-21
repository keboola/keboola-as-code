package telemetry

import (
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const exceptionStacktraceKey = attribute.Key("exception.stacktrace")

// End ends the span. When *err is not nil, it first records the error with its stack trace and sets the status
// to ERROR. The stack is the one the error carries in `%+v`, or else the stack of the End call.
//
//	defer telemetry.End(span, &err)
func End(span trace.Span, err *error) {
	defer span.End()

	if err == nil || *err == nil {
		return
	}

	opts := []trace.EventOption{trace.WithStackTrace(true)}
	if stack := fmt.Sprintf("%+v", *err); stack != (*err).Error() {
		opts = []trace.EventOption{trace.WithAttributes(exceptionStacktraceKey.String(stack))}
	}
	span.RecordError(*err, opts...)
	span.SetStatus(codes.Error, (*err).Error())
}
