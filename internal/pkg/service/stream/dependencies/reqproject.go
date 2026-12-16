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
// Storage token for background execution). Programmatic-token support in general
// requires a configured Kubernetes ServiceAccount token path: when it is empty,
// programmatic tokens are rejected on every endpoint, bearer-safe ones included.
func resolveProjectScope(ctx context.Context, pubReqScp PublicRequestScope, tokenStr string, opts ...ProjectRequestScopeOption) (dependencies.ProjectScope, error) {
	if !dependencies.IsProgrammaticToken(tokenStr) {
		return dependencies.NewProjectDeps(ctx, pubReqScp, tokenStr)
	}

	projectID, err := strconv.Atoi(middleware.ProjectIDFromHeader(ctx))
	if err != nil || projectID <= 0 {
		return nil, svcerrors.WrapWithStatusCode(
			errors.Errorf("programmatic token request missing valid %s header", middleware.ProjectIDHeader),
			http.StatusBadRequest,
		)
	}

	options := projectRequestScopeOptions{}
	for _, opt := range opts {
		opt(&options)
	}

	// Programmatic-token support is a single switch: without a Kubernetes
	// ServiceAccount token path it is disabled entirely ("empty disables
	// programmatic-token support"), on every endpoint. This avoids a
	// half-enabled state where bearer-safe endpoints accept programmatic
	// tokens while the forced-exchange endpoints reject them as "not configured".
	if pubReqScp.KubernetesTokenPath() == "" {
		return nil, svcerrors.WrapWithStatusCode(
			errors.New("programmatic token exchange is not configured (no service account token path)"),
			http.StatusBadRequest,
		)
	}

	// The bearer project-scope builder (on by default): verify the bearer via
	// tokens/verify with the X-KBC-ProjectId header; the resulting scope sends
	// Authorization: Bearer ... and X-KBC-ProjectId on every outgoing request.
	// All sink/source endpoints that mutate a sink Storage token keep the
	// auth-bridge exchange instead (see ForceAuthBridgeExchange).
	if pubReqScp.BearerProjectScope() && !options.forceAuthBridgeExchange {
		prjScp, err := dependencies.NewProjectDepsFromBearer(ctx, pubReqScp, tokenStr, projectID)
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
		return prjScp, nil
	}

	return dependencies.ExchangeProgrammaticToken(ctx, pubReqScp, pubReqScp.KubernetesTokenPath(), tokenStr, projectID)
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
