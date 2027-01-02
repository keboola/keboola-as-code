package dependencies

import (
	"context"
	"net/http"
	"strconv"
	"testing"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// projectRequestScope implements ProjectRequestScope interface.
type projectRequestScope struct {
	PublicRequestScope
	dependencies.ProjectScope
	logger log.Logger
}

// ProjectRequestScopeOption customizes how NewProjectRequestScope builds the scope.
type ProjectRequestScopeOption func(*projectRequestScopeOptions)

type projectRequestScopeOptions struct {
	// forceAuthBridgeExchange makes a programmatic token take the auth-bridge
	// exchange even when the bearer project-scope builder is enabled.
	forceAuthBridgeExchange bool
	// allowNonMasterToken builds the scope for any valid token, the caller applies the rule of the master token.
	allowNonMasterToken bool
	// bearerForCustomRolesOnly keeps the bearer of a person with custom roles only where the exchange is forced.
	bearerForCustomRolesOnly bool
}

// ForceAuthBridgeExchange forces the auth-bridge exchange for a programmatic token
// (kbc_at_*/kbc_pat_*), even when the bearer project-scope builder is enabled. It is
// used by all sink/source endpoints that mutate a sink Storage token (all 12
// sink/source token-mutating endpoints): sink tasks persist a Storage token for
// background execution, so a bearer must never back a sink task.
func ForceAuthBridgeExchange() ProjectRequestScopeOption {
	return func(o *projectRequestScopeOptions) {
		o.forceAuthBridgeExchange = true
	}
}

// AllowNonMasterToken leaves the requirement of a master token to the caller.
func AllowNonMasterToken() ProjectRequestScopeOption {
	return func(o *projectRequestScopeOptions) {
		o.allowNonMasterToken = true
	}
}

// BearerForCustomRolesOnly keeps the bearer of a person with custom roles only on an endpoint with a forced exchange.
// Their operation there touches no sink, so it needs no Storage token, and an exchange would ask for a role token, which
// a role without rights in Storage does not get. Every other caller is exchanged.
func BearerForCustomRolesOnly() ProjectRequestScopeOption {
	return func(o *projectRequestScopeOptions) {
		o.bearerForCustomRolesOnly = true
	}
}

func NewProjectRequestScope(ctx context.Context, pubReqScp PublicRequestScope, tokenStr string, opts ...ProjectRequestScopeOption) (v ProjectRequestScope, err error) {
	ctx, span := pubReqScp.Telemetry().Tracer().Start(ctx, "keboola.go.stream.dependencies.NewProjectRequestScope")
	defer span.End(&err)

	prjScp, err := resolveProjectScope(ctx, pubReqScp, tokenStr, opts...)
	if err != nil {
		return nil, err
	}

	return newProjectRequestScope(pubReqScp, prjScp), nil
}

// resolveProjectScope builds the project scope from the request token. A
// programmatic token (kbc_at_*/kbc_pat_*) either is exchanged for the project's
// Storage token via Connection's auth-bridge (project named by the X-KBC-ProjectId
// header) or, when BearerProjectScope is enabled, is verified via tokens/verify with
// the bearer and the project header and the scope then sends both headers on every
// outgoing request; a legacy Storage token takes the normal verify path. The
// master-token requirement is preserved either way, read from the verified token
// detail. The auth-bridge exchange can be forced with ForceAuthBridgeExchange (used
// by all sink/source endpoints that mutate a sink Storage token, which persist a
// Storage token for background execution). The bearer builder additionally requires a
// configured Kubernetes ServiceAccount token path: when the path is empty, the bearer
// condition below is false and the request falls through to the auth-bridge exchange,
// which rejects the programmatic token as not configured (400) on every endpoint.
func resolveProjectScope(ctx context.Context, pubReqScp PublicRequestScope, tokenStr string, opts ...ProjectRequestScopeOption) (dependencies.ProjectScope, error) {
	options := projectRequestScopeOptions{}
	for _, opt := range opts {
		opt(&options)
	}
	var scopeOpts []dependencies.ProjectScopeOption
	if options.allowNonMasterToken {
		scopeOpts = append(scopeOpts, dependencies.WithoutMasterToken())
	}

	if !dependencies.IsProgrammaticToken(tokenStr) {
		return dependencies.NewProjectDeps(ctx, pubReqScp, tokenStr, scopeOpts...)
	}

	projectID, err := strconv.Atoi(middleware.ProjectIDFromHeader(ctx))
	if err != nil || projectID <= 0 {
		return nil, svcerrors.WrapWithStatusCode(
			errors.Errorf("programmatic token request missing valid %s header", middleware.ProjectIDHeader),
			http.StatusBadRequest,
		)
	}

	// The bearer project-scope builder (on by default): verify the bearer via
	// tokens/verify with the X-KBC-ProjectId header; the resulting scope sends
	// Authorization: Bearer ... and X-KBC-ProjectId on every outgoing request.
	// All sink/source endpoints that mutate a sink Storage token keep the
	// auth-bridge exchange instead (see ForceAuthBridgeExchange). The bearer
	// builder also requires a configured Kubernetes ServiceAccount token path:
	// an empty path falls through to the exchange, which rejects the token as
	// not configured (400) there.
	bearer := !options.forceAuthBridgeExchange || options.bearerForCustomRolesOnly
	if bearer && pubReqScp.BearerProjectScope() && pubReqScp.KubernetesTokenPath() != "" {
		prjScp, err := dependencies.NewProjectDepsFromBearer(ctx, pubReqScp, tokenStr, projectID, scopeOpts...)
		if err != nil {
			// Wrap the failure with the mapped status, so HTTPCodeFrom returns the
			// intended 401/403/429/502 instead of the default 500. Context errors are
			// preserved by the mapper (deadline -> 408, cancel -> 499): a status
			// wrapper takes precedence over HTTPCodeFrom's own context checks, so the
			// wrapper must never stamp 401 over a tokens/verify call that hit the
			// request deadline. The request context is passed in as well, because the
			// SDK rewrites an in-flight cancel to an error without %w, which
			// errors.Is(err, context.Canceled) alone would miss.
			return nil, svcerrors.WrapWithStatusCode(err, dependencies.BearerProjectScopeErrorStatusCode(ctx, err))
		}
		token := prjScp.StorageAPIToken()
		if !options.forceAuthBridgeExchange || (token.IsCustomRoleToken && !token.IsMaster) {
			return prjScp, nil
		}
	}

	// Pass the scope's exchanger HTTP client through (set by tests via
	// dependencies.WithExchangerHTTPClient), so resolver calls use that client
	// instead of the SDK's http.DefaultClient fallback — no global transport swap.
	exchangeOpts := scopeOpts
	if client := pubReqScp.ExchangerHTTPClient(); client != nil {
		exchangeOpts = append(exchangeOpts, dependencies.WithExchangerHTTPClient(client))
	}
	return dependencies.ExchangeProgrammaticToken(ctx, pubReqScp, pubReqScp.KubernetesTokenPath(), tokenStr, projectID, exchangeOpts...)
}

func NewMockedProjectRequestScope(tb testing.TB, ctx context.Context, opts ...dependencies.MockedOption) (ProjectRequestScope, Mocked) {
	tb.Helper()
	pubReqScp, mock := NewMockedPublicRequestScope(tb, ctx, opts...)
	prjReqScp := newProjectRequestScope(pubReqScp, mock)
	return prjReqScp, mock
}

func newProjectRequestScope(pubReqScp PublicRequestScope, prjScp dependencies.ProjectScope) *projectRequestScope {
	d := &projectRequestScope{}
	d.PublicRequestScope = pubReqScp
	d.ProjectScope = prjScp
	d.logger = pubReqScp.Logger()
	return d
}

func (v *projectRequestScope) Logger() log.Logger {
	return v.logger
}

func (v *projectRequestScope) RequestUser() definition.By {
	return definition.ByFromToken(v.StorageAPIToken())
}
