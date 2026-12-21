package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dimfeld/httptreemux/v5"
	"github.com/stretchr/testify/assert"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
)

func TestLoggerMiddleware(t *testing.T) {
	t.Parallel()

	// Create dummy handler
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	// Create dummy handler
	mux := httptreemux.NewContextMux()
	grp := mux.NewGroup("/api")
	grp.GET("/ignored-1", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	grp.GET("/ignored-2", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	grp.GET("/action", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	// Register middleware
	cfg := middleware.NewConfig(
		middleware.WithFilter(func(req *http.Request) bool { return req.URL.Path != "/api/ignored-1" }),
		middleware.WithFilterAccessLog(func(req *http.Request) bool { return req.URL.Path != "/api/ignored-2" }),
	)
	logger := log.NewDebugLogger()
	handler = middleware.Wrap(handler, middleware.RequestInfo(), middleware.Filter(cfg), middleware.Logger(logger, cfg))

	// Send logged request
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/action", nil)
	req.Header.Set("User-Agent", "my-user-agent")
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "OK", rec.Body.String())

	// Send ignored requests
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/ignored-1", nil)
	req.Header.Set("User-Agent", "my-user-agent")
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "OK", rec.Body.String())

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/ignored-2", nil)
	req.Header.Set("User-Agent", "my-user-agent")
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "OK", rec.Body.String())

	// Assert
	expected := `{"level":"info","message":"req 200 /api/action","component":"http","http.status":200,"http.bytes":2,"http.time":"%s","http.client.ip":"192.0.2.1","http.client.agent":"my-user-agent","http.request_id":"%s"}`
	logger.AssertJSONMessages(t, expected)
}

func TestLoggerMiddleware_RedactedQueryParams(t *testing.T) {
	t.Parallel()

	cfg := middleware.NewConfig()
	logger := log.NewDebugLogger()
	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(http.StatusOK) }),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.Logger(logger, cfg),
	)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/cb?foo=bar&CODE=my-code&code=second&%63ode=encoded&St%61te=secret&state=my-state&empty=&flag", nil)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	logs := logger.AllMessages()
	assert.NotContains(t, logs, "my-code")
	assert.NotContains(t, logs, "my-state")
	assert.NotContains(t, logs, "second")
	assert.NotContains(t, logs, "encoded")
	assert.NotContains(t, logs, "secret")
	assert.Contains(t, logs, "/cb?foo=bar&CODE=[redacted]&code=[redacted]&%63ode=[redacted]&St%61te=[redacted]&state=[redacted]&empty=&flag")
}

func TestLoggerMiddleware_RedactedQueryParamsAfterHash(t *testing.T) {
	t.Parallel()

	cfg := middleware.NewConfig()
	logger := log.NewDebugLogger()
	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(http.StatusOK) }),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.Logger(logger, cfg),
	)

	// A request line is not split into URL and fragment: everything after "?" is the query.
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/cb?foo=1#x&code=my-code", nil)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	logs := logger.AllMessages()
	assert.NotContains(t, logs, "my-code")
	assert.Contains(t, logs, "foo=1#x&code=[redacted]")
}

func TestLoggerMiddleware_MasksSecretQueryValues(t *testing.T) {
	t.Parallel()

	cfg := middleware.NewConfig()
	logger := log.NewDebugLogger()
	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(http.StatusOK) }),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.Logger(logger, cfg),
	)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/cb?foo=visible&X-Amz-Security-Token=aws-secret&api-key=my-key&CODE=my-code", nil)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	logs := logger.AllMessages()
	assert.NotContains(t, logs, "aws-secret")
	assert.NotContains(t, logs, "my-key")
	assert.NotContains(t, logs, "my-code")
	assert.Contains(t, logs, "/cb?foo=visible&X-Amz-Security-Token=[redacted]&api-key=[redacted]&CODE=[redacted]")
}

func TestLoggerMiddleware_MasksFirstQueryValueAfterAmpersandInPath(t *testing.T) {
	t.Parallel()

	cfg := middleware.NewConfig()
	logger := log.NewDebugLogger()
	handler := middleware.Wrap(
		http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(http.StatusOK) }),
		middleware.RequestInfo(),
		middleware.Filter(cfg),
		middleware.Logger(logger, cfg),
	)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/a&b?code=first-secret&foo=visible", nil)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	logs := logger.AllMessages()
	assert.NotContains(t, logs, "first-secret")
	assert.Contains(t, logs, "foo=visible")
}
