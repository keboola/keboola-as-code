package proxy_test

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	kbotel "github.com/keboola/go-opentelemetry"
	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/api"
	proxyDependencies "github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/testutil"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

const (
	secretCode   = "secret-oauth-code-4711"
	secretState  = "secret-oauth-state-4712"
	secretCookie = "secret-cookie-4713"
	secretBearer = "secret-bearer-4714"
	secretAPIKey = "secret-api-key-4715"
	callerTrace  = "0af7651916cd43dd8448eb211c80319c"
	callerSpan   = "b7ad6b7169203331"
)

// upstreamApp is a data app that records the headers of the requests it gets.
type upstreamApp struct {
	*httptest.Server
	lock    sync.Mutex
	headers []http.Header
}

func startUpstreamApp(t *testing.T) *upstreamApp {
	t.Helper()

	app := &upstreamApp{}
	mux := http.NewServeMux()
	mux.HandleFunc("/fail", func(w http.ResponseWriter, r *http.Request) {
		app.record(r)
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		app.record(r)
		_, _ = w.Write([]byte("ok"))
	})
	app.Server = httptest.NewServer(mux)
	t.Cleanup(app.Close)
	return app
}

func (a *upstreamApp) record(r *http.Request) {
	a.lock.Lock()
	defer a.lock.Unlock()
	a.headers = append(a.headers, r.Header.Clone())
}

func (a *upstreamApp) lastHeader(t *testing.T) http.Header {
	t.Helper()
	a.lock.Lock()
	defer a.lock.Unlock()
	require.NotEmpty(t, a.headers, "the upstream app got no request")
	return a.headers[len(a.headers)-1]
}

// newTracedProxy starts the proxy handler with the app "123" on the given upstream. The proxy makes its spans with
// the global provider of the recorder, as it does with the provider of Init in production.
func newTracedProxy(t *testing.T, upstream *url.URL) (http.Handler, *teltest.Recorder, proxyDependencies.Mocked) {
	t.Helper()

	// The recorder sets the global providers, so these tests must not run in parallel.
	tel, recorder := teltest.NewRecorder(t, kbotel.WithSpanProcessor(telemetry.NewContextAttributesProcessor()))
	handler, mocked := newProxyWithTracerProvider(t, upstream, tel.TracerProvider())
	return handler, recorder, mocked
}

// newUntracedProxy starts the proxy handler as with OTEL_SDK_DISABLED=true in production.
func newUntracedProxy(t *testing.T, upstream *url.URL) (http.Handler, proxyDependencies.Mocked) {
	t.Helper()

	for _, name := range []string{"OTEL_TRACES_SAMPLER", "OTEL_PROPAGATORS", "KBC_OTEL_REDACTION"} {
		t.Setenv(name, "")
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")

	tracerProvider, meterProvider, propagator := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(tracerProvider)
		otel.SetMeterProvider(meterProvider)
		otel.SetTextMapPropagator(propagator)
	})
	tel, err := kbotel.Init(t.Context())
	require.NoError(t, err)

	return newProxyWithTracerProvider(t, upstream, tel.TracerProvider())
}

func newProxyWithTracerProvider(t *testing.T, upstream *url.URL, tracerProvider trace.TracerProvider) (http.Handler, proxyDependencies.Mocked) {
	t.Helper()

	ctx := t.Context()
	pm := osAssignedPorts{}
	appsAPI := testutil.StartDataAppsAPI(t, pm)
	t.Cleanup(appsAPI.Close)

	cfg := config.New()
	cfg.API.PublicURL, _ = url.Parse("https://hub.keboola.local")
	cfg.SandboxesAPI.URL = appsAPI.URL
	cfg.CsrfTokenSalt = "abc"

	apps := []api.AppConfig{{
		ID:             "123",
		Name:           "public",
		AppSlug:        new("PUBLIC"),
		ProjectID:      "456",
		UpstreamAppURL: upstream.String(),
		AuthRules: []api.Rule{{
			Type:         api.RulePathPrefix,
			Value:        "/",
			AuthRequired: new(false),
		}},
	}, {
		// Without a rule the configuration is invalid, so the proxy itself answers every path with 503.
		ID:             "789",
		Name:           "invalid",
		AppSlug:        new("INVALID"),
		ProjectID:      "456",
		UpstreamAppURL: upstream.String(),
	}}
	appsAPI.Register(apps)

	d, mocked := proxyDependencies.NewMockedServiceScopeWithK8sObjects(
		t, ctx, cfg,
		makeDefaultK8sObjects(apps, upstream.String()),
		dependencies.WithRealHTTPClient(),
		dependencies.WithTelemetry(telemetry.NewForTestWithTracerProvider(t, tracerProvider)),
		dependencies.WithDebugLogger(log.NewDebugLogger(log.WithTraceIDs())),
	)
	registerDefaultK8sApps(t, d.AppStateWatcher())

	return proxy.NewHandler(ctx, d), mocked
}

func serve(t *testing.T, handler http.Handler, target string, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
	maps.Copy(req.Header, header)
	handler.ServeHTTP(rec, req)
	return rec
}

// spanStrings returns every string a span exports: the name, the status, the attributes, the events and the links.
func spanStrings(span sdktrace.ReadOnlySpan) []string {
	out := []string{span.Name(), span.Status().Description}
	add := func(attrs []attribute.KeyValue) {
		for _, kv := range attrs {
			out = append(out, string(kv.Key))
			switch kv.Value.Type() {
			case attribute.STRING:
				out = append(out, kv.Value.AsString())
			case attribute.STRINGSLICE:
				out = append(out, kv.Value.AsStringSlice()...)
			default:
			}
		}
	}
	add(span.Attributes())
	for _, event := range span.Events() {
		out = append(out, event.Name)
		add(event.Attributes)
	}
	for _, link := range span.Links() {
		add(link.Attributes)
	}
	return out
}

func assertNoSecretInSpans(t *testing.T, recorder *teltest.Recorder, secrets ...string) {
	t.Helper()
	require.NotEmpty(t, recorder.Spans())
	for _, span := range recorder.Spans() {
		for _, value := range spanStrings(span) {
			for _, secret := range secrets {
				assert.NotContainsf(t, value, secret, "span %q exports a secret", span.Name())
			}
		}
	}
}

// clientSpans returns the CLIENT spans that call the upstream app.
func clientSpans(recorder *teltest.Recorder, upstream *url.URL) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, span := range recorder.Spans() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}
		for _, kv := range span.Attributes() {
			if kv.Key == "server.address" && kv.Value.AsString() == upstream.Hostname() {
				out = append(out, span)
				break
			}
		}
	}
	return out
}

func serverSpans(recorder *teltest.Recorder) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, span := range recorder.Spans() {
		if span.SpanKind() == trace.SpanKindServer {
			out = append(out, span)
		}
	}
	return out
}

func TestTracing_OAuthCodeAndStateAreMaskedOnProxiedRequest(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	rec := serve(t, handler, "https://public-123.hub.keboola.local/path?code="+secretCode+"&state="+secretState+"&page=2", nil)
	require.Equal(t, http.StatusOK, rec.Code)

	// The test is only meaningful when the client span exists: a request without a parent span makes no span.
	clients := clientSpans(recorder, upstream)
	require.Len(t, clients, 1, "no CLIENT span for the call to the upstream app")
	assert.NotEmpty(t, upstreamApp.lastHeader(t).Get("Traceparent"), "the upstream app got no trace header")
	require.NotEmpty(t, serverSpans(recorder))

	// The URL of the call to the app is cut to the host, the path and the query of end users are not exported.
	attrs := attribute.NewSet(clients[0].Attributes()...)
	fullURL, _ := attrs.Value("url.full")
	assert.Equal(t, upstreamApp.URL, fullURL.AsString())
	for _, key := range []attribute.Key{"url.path", "url.query", "http.target"} {
		assert.Falsef(t, attrs.HasValue(key), "the CLIENT span has %s", key)
	}

	assertNoSecretInSpans(t, recorder, secretCode, secretState)
}

func TestTracing_OAuthCodeAndStateAreMaskedOnCallback(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	serve(t, handler, "https://public-123.hub.keboola.local/_proxy/callback?code="+secretCode+"&state="+secretState, nil)

	require.NotEmpty(t, serverSpans(recorder))
	assertNoSecretInSpans(t, recorder, secretCode, secretState)
}

func TestTracing_OAuthCodeAndStateAreMaskedWhenUpstreamFails(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	// The transport error carries the URL of the request in its text.
	upstreamApp.Close()
	rec := serve(t, handler, "https://public-123.hub.keboola.local/path?code="+secretCode+"&state="+secretState, nil)
	require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)

	clients := clientSpans(recorder, upstream)
	require.Len(t, clients, 1, "no CLIENT span for the call to the upstream app")
	assert.Equal(t, codes.Error, clients[0].Status().Code)

	assertNoSecretInSpans(t, recorder, secretCode, secretState)
}

func TestTracing_SecretHeadersAreNotOnSpans(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	serve(t, handler, "https://public-123.hub.keboola.local/path", http.Header{
		"Cookie":        {"session=" + secretCookie},
		"Authorization": {"Bearer " + secretBearer},
		"X-Api-Key":     {secretAPIKey},
	})

	require.NotEmpty(t, serverSpans(recorder))
	assertNoSecretInSpans(t, recorder, secretCookie, secretBearer, secretAPIKey)
}

func TestTracing_SecretHeadersAreNotOnSpansOfAPIRequest(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	serve(t, handler, "https://hub.keboola.local/_proxy/api/v1/health-check", http.Header{
		"Authorization": {"Bearer " + secretBearer},
		"X-Api-Key":     {secretAPIKey},
	})

	// The proxy server span and the span of the API server in it.
	require.Len(t, serverSpans(recorder), 2)
	assertNoSecretInSpans(t, recorder, secretBearer, secretAPIKey)
}

func TestTracing_ClientSpanHasAttributesOfApp(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	serve(t, handler, "https://public-123.hub.keboola.local/path", nil)

	clients := clientSpans(recorder, upstream)
	require.Len(t, clients, 1)
	attrs := attribute.NewSet(clients[0].Attributes()...)
	appID, _ := attrs.Value("proxy.app.id")
	assert.Equal(t, "123", appID.AsString())
}

func TestTracing_IncomingTraceparentIsLinkedNotContinued(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	serve(t, handler, "https://public-123.hub.keboola.local/path", http.Header{
		"Traceparent": {"00-" + callerTrace + "-" + callerSpan + "-01"},
	})

	servers := serverSpans(recorder)
	require.Len(t, servers, 1)
	server := servers[0]
	assert.False(t, server.Parent().IsValid(), "the span of an end-user request must be a new root")
	assert.NotEqual(t, callerTrace, server.SpanContext().TraceID().String())
	require.Len(t, server.Links(), 1)
	assert.Equal(t, callerTrace, server.Links()[0].SpanContext.TraceID().String())

	// The app gets the trace of the proxy, not the trace of the end user.
	sent := upstreamApp.lastHeader(t).Get("Traceparent")
	assert.Contains(t, sent, server.SpanContext().TraceID().String())
}

func TestTracing_APIRequestKeepsOneTrace(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	rec := serve(t, handler, "https://hub.keboola.local/_proxy/api/v1/health-check", http.Header{
		"Traceparent": {"00-" + callerTrace + "-" + callerSpan + "-01"},
	})
	require.Less(t, rec.Code, http.StatusInternalServerError)

	// The proxy server span and the span of the API server in it are the only spans of the request.
	spans := serverSpans(recorder)
	require.Len(t, spans, 2)
	traceID := spans[0].SpanContext().TraceID()
	assert.NotEqual(t, callerTrace, traceID.String())
	for _, span := range spans {
		assert.Equalf(t, traceID, span.SpanContext().TraceID(), "span %q is in another trace", span.Name())
	}
}

func TestTracing_ProxiedServerErrorIsNotAnError(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	rec := serve(t, handler, "https://public-123.hub.keboola.local/fail", nil)
	require.Equal(t, http.StatusInternalServerError, rec.Code)

	servers := serverSpans(recorder)
	require.Len(t, servers, 1)
	assert.Equal(t, codes.Ok, servers[0].Status().Code)
}

func TestTracing_InternalPathServerErrorIsAnError(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	rec := serve(t, handler, "https://invalid-789.hub.keboola.local/_proxy/sign_in", nil)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)

	servers := serverSpans(recorder)
	require.Len(t, servers, 1)
	assert.Equal(t, codes.Error, servers[0].Status().Code)
}

func TestTracing_LogsOfRequestHaveTraceIDs(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, mocked := newTracedProxy(t, upstream)

	// The request fails in the handler, with a log message.
	rec := serve(t, handler, "https://public-123.foo.bar.local/path", nil)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	servers := serverSpans(recorder)
	require.Len(t, servers, 1)
	logs := mocked.DebugLogger().AllMessages()
	assert.Contains(t, logs, `"trace_id":"`+servers[0].SpanContext().TraceID().String()+`"`)
	assert.Contains(t, logs, `"span_id":"`+servers[0].SpanContext().SpanID().String()+`"`)
}

func TestTracing_HealthCheckHasNoSpan(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)
	before := len(recorder.Spans())

	rec := serve(t, handler, "https://hub.keboola.local/health-check", http.Header{"Host": {"KubernetesLivenessProbe"}})
	require.Equal(t, http.StatusOK, rec.Code)

	assert.Empty(t, serverSpans(recorder))
	assert.Len(t, recorder.Spans(), before)
}

func TestTracing_ConfigLoadIsInTraceOfRequest(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	upstreamApp := startUpstreamApp(t)
	upstream, err := url.Parse(upstreamApp.URL)
	require.NoError(t, err)
	handler, recorder, _ := newTracedProxy(t, upstream)

	serve(t, handler, "https://public-123.hub.keboola.local/path", nil)

	servers := serverSpans(recorder)
	require.Len(t, servers, 1)
	server := servers[0]
	attrs := attribute.NewSet(server.Attributes()...)
	appID, _ := attrs.Value("context.appId")
	assert.Equal(t, "123", appID.AsString())

	var loads []sdktrace.ReadOnlySpan
	for _, span := range recorder.Spans() {
		if strings.HasSuffix(span.Name(), "Loader.GetConfig") {
			loads = append(loads, span)
		}
	}
	require.Len(t, loads, 1)
	assert.Equal(t, server.SpanContext().TraceID(), loads[0].SpanContext().TraceID())
	assert.Equal(t, server.SpanContext().SpanID(), loads[0].Parent().SpanID())
}

func TestTracing_ServerSpanIsNamedAfterRoute(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	tests := []struct {
		name, target, route string
	}{
		{"callback", "https://public-123.hub.keboola.local/_proxy/callback", "/_proxy/callback"},
		{"sign_in", "https://public-123.hub.keboola.local/_proxy/sign_in", "/_proxy/sign_in"},
		{"sign_out", "https://public-123.hub.keboola.local/_proxy/sign_out", "/_proxy/sign_out"},
		{"form", "https://public-123.hub.keboola.local/_proxy/form", "/_proxy/form"},
		{"selection", "https://public-123.hub.keboola.local/_proxy/selection", "/_proxy/selection"},
		{"preview", "https://public-123.hub.keboola.local/_proxy/preview", "/_proxy/preview"},
		{"app_user_token", "https://public-123.hub.keboola.local/_proxy/app-user-token", "/_proxy/app-user-token"},
		{"other internal", "https://public-123.hub.keboola.local/_proxy/assets/styles.css", "/_proxy/*"},
		{"api", "https://hub.keboola.local/_proxy/api/v1/health-check", "/_proxy/api/*"},
		{"app", "https://public-123.hub.keboola.local/users/secret-user-4711/orders?x=1", "/*"},
		{"unknown host", "https://unknown.hub.keboola.local/users/secret-user-4711", "/*"},
	}
	for _, tc := range tests { //nolint:paralleltest // the recorder sets the global providers
		t.Run(tc.name, func(t *testing.T) {
			upstreamApp := startUpstreamApp(t)
			upstream, err := url.Parse(upstreamApp.URL)
			require.NoError(t, err)
			handler, recorder, _ := newTracedProxy(t, upstream)

			serve(t, handler, tc.target, nil)

			var roots []sdktrace.ReadOnlySpan
			for _, span := range serverSpans(recorder) {
				if !span.Parent().IsValid() {
					roots = append(roots, span)
				}
			}
			require.Len(t, roots, 1)
			assert.Equal(t, "GET "+tc.route, roots[0].Name())
			assert.Contains(t, roots[0].Attributes(), attribute.String("http.route", tc.route))
			assert.NotContains(t, roots[0].Name(), "secret-user-4711")
		})
	}
}

const (
	w3cTrace     = "11111111111111111111111111111111"
	b3Trace      = "22222222222222222222222222222222"
	b3MultiTrace = "33333333333333333333333333333333"
	w3cSpan      = "4444444444444444"
	b3Span       = "5555555555555555"
	b3MultiSpan  = "6666666666666666"
	b3Parent     = "7777777777777777"
)

func callerTraceHeaders() map[string]http.Header {
	w3c := http.Header{}
	w3c.Set("traceparent", "00-"+w3cTrace+"-"+w3cSpan+"-01")
	w3c.Set("tracestate", "vendor=caller-state")
	single := http.Header{}
	single.Set("b3", b3Trace+"-"+b3Span+"-1-"+b3Parent)
	multi := http.Header{}
	multi.Set("X-B3-TraceId", b3MultiTrace)
	multi.Set("X-B3-SpanId", b3MultiSpan)
	multi.Set("X-B3-ParentSpanId", b3Parent)
	multi.Set("X-B3-Sampled", "1")
	multi.Set("X-B3-Flags", "1")
	all := http.Header{}
	for _, h := range []http.Header{w3c, single, multi} {
		maps.Copy(all, h)
	}
	return map[string]http.Header{"w3c": w3c, "b3 single": single, "b3 multi": multi, "all": all}
}

func assertNoCallerTrace(t *testing.T, sent http.Header, logs string) {
	t.Helper()
	for _, id := range []string{w3cTrace, b3Trace, b3MultiTrace, w3cSpan, b3Span, b3MultiSpan, b3Parent, "caller-state"} {
		for name, values := range sent {
			assert.NotContainsf(t, strings.Join(values, ","), id, "the upstream app got a value of the caller in %s", name)
		}
		assert.NotContains(t, logs, id, "a log message has a value of the caller")
	}
	assert.Contains(t, logs, "req 200", "there is no access log to check")
}

func TestTracing_UpstreamGetsOnlyTraceOfProxy(t *testing.T) { //nolint:paralleltest // the recorder sets the global providers
	for name, header := range callerTraceHeaders() { //nolint:paralleltest // the recorder sets the global providers
		t.Run(name, func(t *testing.T) {
			upstreamApp := startUpstreamApp(t)
			upstream, err := url.Parse(upstreamApp.URL)
			require.NoError(t, err)
			handler, recorder, mocked := newTracedProxy(t, upstream)

			require.Equal(t, http.StatusOK, serve(t, handler, "https://public-123.hub.keboola.local/path", header).Code)

			clients := clientSpans(recorder, upstream)
			require.Len(t, clients, 1)
			traceID := clients[0].SpanContext().TraceID().String()
			spanID := clients[0].SpanContext().SpanID().String()
			sent := upstreamApp.lastHeader(t)
			assert.Equal(t, "00-"+traceID+"-"+spanID+"-01", sent.Get("traceparent"))
			assert.Equal(t, traceID, sent.Get("X-B3-TraceId"))
			assert.Equal(t, spanID, sent.Get("X-B3-SpanId"))
			for _, header := range []string{"b3", "tracestate", "X-B3-ParentSpanId"} {
				assert.Emptyf(t, sent.Get(header), "the upstream app got %s", header)
			}
			assertNoCallerTrace(t, sent, mocked.DebugLogger().AllMessages())
		})
	}
}

func TestTracing_CallerTraceIsNotForwardedWithDisabledSDK(t *testing.T) { //nolint:paralleltest // the test sets the global providers
	for name, header := range callerTraceHeaders() { //nolint:paralleltest // the test sets the global providers
		t.Run(name, func(t *testing.T) {
			upstreamApp := startUpstreamApp(t)
			upstream, err := url.Parse(upstreamApp.URL)
			require.NoError(t, err)
			handler, mocked := newUntracedProxy(t, upstream)

			require.Equal(t, http.StatusOK, serve(t, handler, "https://public-123.hub.keboola.local/path", header).Code)

			sent := upstreamApp.lastHeader(t)
			for name := range header {
				assert.Emptyf(t, sent.Get(name), "the upstream app got %s", name)
			}
			assertNoCallerTrace(t, sent, mocked.DebugLogger().AllMessages())
		})
	}
}
