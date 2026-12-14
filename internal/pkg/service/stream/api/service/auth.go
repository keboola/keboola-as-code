package service

import (
	"context"
	"strings"

	"github.com/dimfeld/httptreemux/v5"
	goa "goa.design/goa/v3/pkg"
	"goa.design/goa/v3/security"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// requiresStorageTokenExchange reports whether the goa endpoint mutates a
// Storage token for a Keboola table sink (tokenForSink/deleteToken), directly
// or via the source->sink cascade. Those endpoints persist a Storage token for
// the background execution of the sink, so a programmatic token must be
// exchanged via the auth-bridge there, never passed on as a bearer.
func requiresStorageTokenExchange(method string) bool {
	switch method {
	// Sink endpoints that create, update, enable, disable, undelete, change
	// settings of, or roll back a sink - each runs a task that activates or
	// deactivates the sink.
	case "CreateSink", "UpdateSink", "DeleteSink",
		"EnableSink", "DisableSink", "UndeleteSink",
		"UpdateSinkSettings", "RollbackSinkVersion":
		return true
	// Source endpoints that cascade to their sinks (enable/disable/undelete)
	// or delete the whole source subtree including sinks.
	case "EnableSource", "DisableSource", "DeleteSource", "UndeleteSource":
		return true
	default:
		return false
	}
}

func (s *service) APIKeyAuth(ctx context.Context, tokenStr string, scheme *security.APIKeyScheme) (context.Context, error) {
	if scheme.Name != "storage-api-token" {
		panic(errors.Errorf("unexpected security scheme: %#v", scheme))
	}

	pubReqScp := ctx.Value(dependencies.PublicRequestScopeCtxKey).(dependencies.PublicRequestScope)

	// Setup project request scope, it includes authentication.
	// All sink/source endpoints that mutate a sink Storage token keep the
	// auth-bridge exchange for programmatic tokens even when the bearer
	// project-scope builder is enabled: sink tasks persist a Storage token for
	// background execution, so a bearer must never back a sink task.
	var scopeOpts []dependencies.ProjectRequestScopeOption
	if method, _ := ctx.Value(goa.MethodKey).(string); requiresStorageTokenExchange(method) {
		scopeOpts = append(scopeOpts, dependencies.ForceAuthBridgeExchange())
	}
	prjReqScp, err := dependencies.NewProjectRequestScope(ctx, pubReqScp, tokenStr, scopeOpts...)
	if err == nil {
		ctx = context.WithValue(ctx, dependencies.ProjectRequestScopeCtxKey, prjReqScp)
		ctx = context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, prjReqScp.KeboolaProjectAPI())
	} else {
		return nil, err
	}

	routerData := httptreemux.ContextData(ctx)
	if routerData == nil {
		return ctx, err
	}

	// Setup branch, source and sink request scopes
	branch := strings.Contains(routerData.Route(), ":branchId")
	source := branch && strings.Contains(routerData.Route(), ":sourceId")
	sink := source && strings.Contains(routerData.Route(), ":sinkId")

	var branchReqScp dependencies.BranchRequestScope
	if branch {
		branchID := key.BranchIDOrDefault(routerData.Params()["branchId"])
		if branchReqScp, err = dependencies.NewBranchRequestScope(ctx, prjReqScp, branchID); err == nil {
			ctx = context.WithValue(ctx, dependencies.BranchRequestScopeCtxKey, branchReqScp)
		} else {
			return nil, err
		}
	}

	var sourceReqScp dependencies.SourceRequestScope
	if source {
		sourceID := key.SourceID(routerData.Params()["sourceId"])
		sourceReqScp = dependencies.NewSourceRequestScope(branchReqScp, sourceID)
		ctx = context.WithValue(ctx, dependencies.SourceRequestScopeCtxKey, sourceReqScp)
	}

	if sink {
		sinkID := key.SinkID(routerData.Params()["sinkId"])
		sinkReqScp := dependencies.NewSinkRequestScope(sourceReqScp, sinkID)
		ctx = context.WithValue(ctx, dependencies.SinkRequestScopeCtxKey, sinkReqScp)
	}

	return ctx, err
}
