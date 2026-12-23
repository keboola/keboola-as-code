package telemetry

import (
	"fmt"
	"reflect"
	"runtime"

	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"
	"golang.org/x/xerrors"
)

const (
	attrError           = attribute.Key("error")
	attrErrorType       = attribute.Key("error.type")
	attrErrorDetails    = attribute.Key("error.details")
	attrErrorStackTrace = attribute.Key("error.stack")
	stackTraceLength    = 20
)

// ErrorAttrs returns the attributes that describe the error in a log message: its message, type and stack trace and,
// for an error that formats itself, its details. The stack trace is the one of the error, or of the caller.
func ErrorAttrs(err error) (out []attribute.KeyValue) {
	errMsg := err.Error()
	errType := typeStr(err)
	out = []attribute.KeyValue{
		semconv.ExceptionMessage(errMsg),
		semconv.ExceptionType(errType),
		attrError.String(errMsg),
		attrErrorType.String(errType),
	}

	if v, ok := err.(stackTracer); ok { //nolint: errorlint
		out = append(out, attrErrorStackTrace.String(formatStackTrace(v.StackTrace())))
	} else {
		out = append(out, attrErrorStackTrace.String(callerStackTrace()))
	}

	switch err.(type) { //nolint: errorlint
	case xerrors.Formatter, fmt.Formatter:
		out = append(out, attrErrorDetails.String(fmt.Sprintf("%+v", err)))
	}

	return out
}

// callerStackTrace returns the stack trace of the caller of ErrorAttrs.
func callerStackTrace() string {
	pcs := make([]uintptr, stackTraceLength)
	return formatStackTrace(pcs[:runtime.Callers(3, pcs)])
}

func typeStr(i any) string {
	t := reflect.TypeOf(i)
	if t.PkgPath() == "" && t.Name() == "" {
		return t.String() // build-in type
	}
	return fmt.Sprintf("%s.%s", t.PkgPath(), t.Name())
}
