package proxy

import (
	"context"
	"net/http"
	"strings"
	"time"

	telhttp "github.com/keboola/go-opentelemetry/telhttp"
	oautproxylogger "github.com/oauth2-proxy/oauth2-proxy/v7/pkg/logger"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	appsproxyGen "github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/api/gen/apps_proxy"
	appsproxyGenSvr "github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/api/gen/http/apps_proxy/server"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/api/openapi"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/api/service"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/appconfig"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/apphandler/authproxy/oauthproxy/logging"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/approuter"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/servicectx"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
	swaggerui "github.com/keboola/keboola-as-code/third_party"
)

const (
	readHeaderTimeout = 10 * time.Second

	ErrorNamePrefix   = "apps-proxy."
	ExceptionIDPrefix = "keboola-apps-proxy-"
)

func StartServer(ctx context.Context, d dependencies.ServiceScope) error {
	logger := d.Logger()
	cfg := d.Config()

	handler := NewHandler(ctx, d)

	// Start HTTP server
	srv := &http.Server{Addr: cfg.API.Listen, Handler: handler, ReadHeaderTimeout: readHeaderTimeout}
	srv.ErrorLog = log.NewStdErrorLogger(d.Logger().WithComponent("http-server"))
	proc := d.Process()
	proc.Add(func(shutdown servicectx.ShutdownFn) {
		// Start HTTP server in a separate goroutine.
		logger.Infof(ctx, "HTTP server listening on %q", cfg.API.Listen)
		serverErr := srv.ListenAndServe() // ListenAndServe blocks while the server is running
		shutdown(context.WithoutCancel(ctx), serverErr)
	})

	registerGracefulShutdown(proc, logger, srv, cfg.Upstream.HTTPTimeout)

	return nil
}

// registerGracefulShutdown drains in-flight requests for up to drainTimeout.
// Shutdown callbacks run sequentially and the session flush runs after this one,
// so the pod's terminationGracePeriodSeconds (kbc-stacks apps-proxy chart) must
// exceed drainTimeout plus the session drain.
func registerGracefulShutdown(proc *servicectx.Process, logger log.Logger, srv *http.Server, drainTimeout time.Duration) {
	proc.OnShutdown(func(ctx context.Context) {
		ctx, cancel := context.WithTimeoutCause(ctx, drainTimeout, errors.New("graceful shutdown timeout"))
		defer cancel()

		logger.Infof(ctx, "shutting down HTTP server at %q", srv.Addr)

		if err := srv.Shutdown(ctx); err != nil {
			logger.Errorf(ctx, `HTTP server shutdown error: %s`, err)
		}
		logger.Info(ctx, "HTTP server shutdown finished")
	})
}

func NewHandler(ctx context.Context, d dependencies.ServiceScope) http.Handler {
	// Setup OAuth2Proxy singleton global logger
	loggerWriter := logging.NewLoggerWriter(d.Logger().WithComponent("oauth2proxy"), "info")
	oautproxylogger.SetOutput(loggerWriter)
	// Cannot separate errors from info because oauthproxy will override its error writer with either
	// the info writer or os.Stderr depending on Logging.ErrToInfo value whenever a new proxy instance is created
	oautproxylogger.SetErrOutput(loggerWriter)

	mux := http.NewServeMux()

	// Register static assets
	d.PageWriter().MountAssets(mux)

	// Create service
	svc, err := service.New(ctx, d)
	if err != nil {
		return nil
	}

	apiServer := httpserver.New(ctx, d, httpserver.Config{
		ErrorNamePrefix:   ErrorNamePrefix,
		ExceptionIDPrefix: ExceptionIDPrefix,
		MiddlewareOptions: []middleware.Option{
			middleware.WithRedactedHeader("X-StorageAPI-Token"),
			middleware.WithRedactedQueryParam(middleware.SecretQueryParams()...),
			middleware.WithAllowedHeaders(spanHeaders()...),
			// The trace of the request is continued from the outer server span, see serverSpan.
			middleware.WithPropagators(propagation.NewCompositeTextMapPropagator()),
		},
		Mount: func(c httpserver.Components) {
			// Create public request deps for each request
			c.Use(func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					next.ServeHTTP(w, req.WithContext(context.WithValue(
						req.Context(),
						dependencies.PublicRequestScopeCtxKey, dependencies.NewPublicRequestScope(d, req),
					)))
				})
			})

			// Create server with endpoints
			docsFs := http.FS(openapi.Fs)
			swaggerUIFs := http.FS(swaggerui.SwaggerFS)
			endpoints := appsproxyGen.NewEndpoints(svc)
			endpoints.Use(middleware.OpenTelemetryExtractEndpoint())
			server := appsproxyGenSvr.New(endpoints, c.Muxer, c.Decoder, c.Encoder, c.ErrorHandler, c.ErrorFormatter, docsFs, docsFs, docsFs, docsFs, swaggerUIFs)

			// Mount endpoints
			server.Mount(c.Muxer)
		},
	})
	mux.Handle("/_proxy/api/", apiServer.Handler)

	// Register applications router
	mux.Handle("/", approuter.New(d))

	// Wrap handler with middlewares
	middlewareCfg := middleware.NewConfig(
		middleware.WithRedactedQueryParam(middleware.SecretQueryParams()...),
		middleware.WithAllowedHeaders(spanHeaders()...),
	)
	return middleware.Wrap(
		mux,
		stripInternalHeaders(),
		middleware.RequestInfo(),
		middleware.Filter(middlewareCfg),
		serverSpan(middlewareCfg),
		appconfig.Middleware(d.AppConfigLoader(), d.AppStateWatcher(), d.Config().API.PublicURL.Host),
		middleware.Logger(d.Logger(), middlewareCfg),
	)
}

// spanHeaders returns the only headers recorded in the span of a request. The proxy gets the headers of end users and of
// the apps, and their names and values are not known.
func spanHeaders() []string {
	return []string{
		"Accept", "Accept-Encoding", "Accept-Language", "Cache-Control", "Connection", "Content-Encoding", "Content-Length",
		"Content-Type", "Host", "Location", "Origin", "Upgrade", config.RequestIDHeader,
	}
}

// serverSpan creates the server span of the request. The span is a new root, with a link to the trace of the caller,
// because end users send their own trace headers. A proxied request is always OK, regardless of the status code,
// the error is on the side of the app. The probes of Kubernetes, the path /health-check, have no span.
func serverSpan(cfg middleware.Config) middleware.Middleware {
	inner := middleware.Merge(spanRoute(), middleware.OpenTelemetryAttributes(cfg), proxiedRequestOK())
	return func(next http.Handler) http.Handler {
		return telhttp.Handler(inner(next), telhttp.WithPublicEndpoint(), telhttp.WithExcludedPaths("/health-check"))
	}
}

// spanRoute names the server span after a route with a few values. The path of an app is never in the name.
func spanRoute() middleware.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			telhttp.SetRoute(req.Context(), routeOfPath(req.URL.Path))
			next.ServeHTTP(w, req)
		})
	}
}

func routeOfPath(path string) string {
	switch path {
	case config.InternalPrefix + "/callback",
		config.InternalPrefix + "/sign_in",
		config.InternalPrefix + "/sign_out",
		config.InternalPrefix + "/form",
		config.InternalPrefix + "/selection",
		config.InternalPrefix + "/preview",
		config.InternalPrefix + "/app-user-token":
		return path
	default:
	}
	switch {
	case path == config.InternalPrefix+"/api" || strings.HasPrefix(path, config.InternalPrefix+"/api/"):
		return config.InternalPrefix + "/api/*"
	case config.IsInternalPath(path):
		return config.InternalPrefix + "/*"
	default:
		return "/*"
	}
}

func proxiedRequestOK() middleware.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			next.ServeHTTP(w, req)
			if !config.IsInternalPath(req.URL.Path) {
				trace.SpanFromContext(req.Context()).SetStatus(codes.Ok, "proxied request")
			}
		})
	}
}

// stripInternalHeaders deletes inbound X-Kbc-* headers: apps-proxy sets them itself, a client copy must never pass.
func stripInternalHeaders() middleware.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			for name := range req.Header {
				if strings.HasPrefix(strings.ToLower(name), "x-kbc-") {
					req.Header.Del(name)
				}
			}
			next.ServeHTTP(w, req)
		})
	}
}
