package middleware

import (
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	goaHttpMiddleware "goa.design/goa/v3/http/middleware"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/ip"
)

func Logger(baseLogger log.Logger, cfg Config) Middleware {
	logger := baseLogger.WithComponent("http")
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			// Skip access log if it is disabled
			if isAccessLogDisabled(req) {
				next.ServeHTTP(w, req)
				return
			}

			// Capture response
			started := time.Now()
			rw := goaHttpMiddleware.CaptureResponse(w) //nolint:staticcheck // deprecated, information should be loaded from OTEL span
			next.ServeHTTP(rw, req)

			// Log
			userAgent := req.Header.Get("User-Agent")
			logger.
				With(
					attribute.Int("http.status", rw.StatusCode),
					attribute.Int("http.bytes", rw.ContentLength),
					attribute.String("http.time", time.Since(started).String()),
					attribute.String("http.client.ip", log.Sanitize(ip.From(req).String())),
					attribute.String("http.client.agent", userAgent),
				).
				Infof(req.Context(), "req %d %s", rw.StatusCode, log.Sanitize(redactedURL(req.URL, cfg)))
		})
	}
}

// redactedURL returns the URL with the values of the configured query parameters replaced by maskedValue.
func redactedURL(u *url.URL, cfg Config) string {
	if u.RawQuery == "" || len(cfg.redactedQueryParams) == 0 {
		return u.String()
	}
	pairs := strings.Split(u.RawQuery, "&")
	for i, pair := range pairs {
		rawKey, _, hasValue := strings.Cut(pair, "=")
		if !hasValue {
			continue
		}
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			key = rawKey
		}
		if _, found := cfg.redactedQueryParams[strings.ToLower(key)]; found {
			pairs[i] = rawKey + "=" + maskedValue
		}
	}
	masked := *u
	masked.RawQuery = strings.Join(pairs, "&")
	return masked.String()
}
