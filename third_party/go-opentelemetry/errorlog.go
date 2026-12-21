package telemetry

import (
	"log/slog"
	"os"

	"go.opentelemetry.io/otel"
)

// newLogger returns the logger of the package: one JSON object per line on stderr, as the services log.
func newLogger() *slog.Logger {
	//nolint:forbidigo // Init is the only place that reports the errors of the SDK, and stderr is where they go.
	return slog.New(slog.NewJSONHandler(os.Stderr, nil))
}

// setErrorHandler sends the errors of the SDK, such as a failed export, to the logger. The default handler of the SDK
// writes plain text.
func setErrorHandler(logger *slog.Logger) {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Error("opentelemetry error", slog.Any("error", err))
	}))
}

// warnAboutPropagators reports the names of OTEL_PROPAGATORS that were not used, in one line.
func warnAboutPropagators(logger *slog.Logger, unknown []string, defaulted bool) {
	switch {
	case len(unknown) == 0:
	case defaulted:
		logger.Warn(
			"opentelemetry: no supported value in OTEL_PROPAGATORS, using the default",
			slog.Any("values", unknown),
			slog.String("default", defaultPropagators),
		)
	default:
		logger.Warn(
			"opentelemetry: unsupported values of OTEL_PROPAGATORS are skipped",
			slog.Any("values", unknown),
		)
	}
}
