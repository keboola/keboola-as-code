package api

import (
	"context"
	"net/http"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	apiServer "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/http/stream/server"
	streamGen "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/openapi"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/service"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
	swaggerui "github.com/keboola/keboola-as-code/third_party"
)

const (
	ErrorNamePrefix   = "stream.api."
	ExceptionIDPrefix = "keboola-stream-api-"

	//nolint:gosec // G101: This is a header name constant, not hardcoded credentials
	StorageTokenHeader = "X-StorageAPI-Token"
)

func Start(ctx context.Context, d dependencies.APIScope, cfg config.Config) error {
	// Sink tokens whose deletion failed are deleted again in the background.
	tokenRemovalGroup, err := d.DistributionNode().Group(bridge.TokenRemovalGroup)
	if err != nil {
		return err
	}
	d.KeboolaSinkBridge().StartTokenRemovalRetry(tokenRemovalGroup)

	// Start HTTP server
	return NewServer(ctx, d, cfg).Start(ctx)
}

// NewServer builds the stream API HTTP server (not started yet), so tests can
// serve it via httptest and exercise the full middleware + Goa handler stack.
func NewServer(ctx context.Context, d dependencies.APIScope, cfg config.Config) *httpserver.HTTPServer {
	// Create service
	svc := service.New(d, cfg)

	return httpserver.New(ctx, d, httpserver.Config{
		ListenAddress:     cfg.API.Listen,
		ErrorNamePrefix:   ErrorNamePrefix,
		ExceptionIDPrefix: ExceptionIDPrefix,
		MiddlewareOptions: []middleware.Option{
			middleware.WithRedactedRouteParam("secret"),
			middleware.WithRedactedHeader(StorageTokenHeader),
			middleware.WithPropagators(propagation.TraceContext{}),
			// Ignore health checks
			middleware.WithFilter(func(req *http.Request) bool {
				return req.URL.Path != "/health-check"
			}),
		},
		BeforeLoggerMiddlewares: []middleware.Middleware{
			// First: the middlewares below move and verify the credential headers.
			refuseWorkloadTokens(d.Logger()),
			// Accept a programmatic token sent as `Authorization: Bearer <token>` by
			// promoting it into the storage-token header before anything reads it.
			middleware.BearerToken(StorageTokenHeader),
			// Inject PublicRequestScope early so ProjectScope middleware can use it.
			func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					next.ServeHTTP(w, req.WithContext(context.WithValue(
						req.Context(),
						dependencies.PublicRequestScopeCtxKey, dependencies.NewPublicRequestScope(d, req),
					)))
				})
			},
			// ProjectScope middleware: Creates ProjectRequestScope early from token header
			// and enriches context with project-level attributes.
			// This allows downstream middlewares (especially Logger) to access project attributes.
			middleware.ProjectScope(middleware.ProjectScopeConfig{
				ProjectScopeCtxKey: dependencies.ProjectRequestScopeCtxKey,
				PublicScopeCtxKey:  dependencies.PublicRequestScopeCtxKey,
				TokenHeader:        StorageTokenHeader,
				CreateProjectScope: func(ctx context.Context, publicScope any, token string) (any, error) {
					pubScp, ok := publicScope.(dependencies.PublicRequestScope)
					if !ok {
						return nil, errors.New("invalid public scope type")
					}
					// The same requirement as the authentication has, so the scope carries the project of a person with
					// custom roles too.
					var opts []dependencies.ProjectRequestScopeOption
					if pubScp.AuthzCheckEnabled() {
						opts = append(opts, dependencies.AllowNonMasterToken())
					}
					return dependencies.NewProjectRequestScope(ctx, pubScp, token, opts...)
				},
				AttributeExtractor: func(projectScope any) []attribute.KeyValue {
					if ps, ok := projectScope.(dependencies.ProjectRequestScope); ok {
						return []attribute.KeyValue{
							attribute.String("stream.projectId", ps.ProjectID().String()),
						}
					}
					return nil
				},
			}),
			// Telemetry middleware: Enriches context and span with route-specific attributes.
			middleware.Telemetry(
				middleware.RouteAttributes(
					middleware.TreeMuxParamExtractor,
					map[string]string{
						"branchId": "stream.branch.id",
					},
				),
			),
		},
		Mount: func(c httpserver.Components) {
			// Create server with endpoints
			docsFs := http.FS(openapi.Fs)
			swaggerFs := http.FS(swaggerui.SwaggerFS)
			endpoints := streamGen.NewEndpoints(svc)
			endpoints.Use(middleware.OpenTelemetryExtractEndpoint())
			server := apiServer.New(endpoints, c.Muxer, c.Decoder, c.Encoder, c.ErrorHandler, c.ErrorFormatter, docsFs, docsFs, docsFs, docsFs, swaggerFs)

			// Mount endpoints
			server.Mount(c.Muxer)
			for _, m := range server.Mounts {
				c.Logger.Debugf(ctx, "HTTP %q mounted on %s %s", m.Method, m.Verb, m.Pattern)
			}
		},
	})
}
