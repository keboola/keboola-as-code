package service

import (
	"context"
	"strings"

	"github.com/dimfeld/httptreemux/v5"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	goa "goa.design/goa/v3/pkg"
	"goa.design/goa/v3/security"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// causeCredential is the credential of the request in the form Connection reads it: a programmatic token is a bearer,
// a Storage token goes as is.
func causeCredential(tokenStr string) string {
	if !keboola.IsProgrammaticToken(tokenStr) {
		return tokenStr
	}

	if scheme, rest, ok := strings.Cut(tokenStr, " "); ok && strings.EqualFold(scheme, "Bearer") {
		tokenStr = strings.TrimSpace(rest)
	}

	return "Bearer " + tokenStr
}

// requiresStorageTokenExchange reports whether the goa endpoint mutates a
// Storage token for a Keboola table sink (tokenForSink/deleteToken), directly
// or via the source->sink cascade. Those endpoints persist a Storage token for
// the background execution of the sink, so a programmatic token must be
// exchanged via the auth-bridge there, never passed on as a bearer.
//
// The function fails closed: only the explicitly allowlisted bearer-safe
// endpoints return false, anything else - a missing, renamed, or newly added
// goa.MethodKey - takes the auth-bridge exchange, which works for every
// endpoint.
func requiresStorageTokenExchange(method string) bool {
	switch method {
	// Bearer-safe endpoints: reads, statistics, source operations that do not
	// touch a sink Storage token, and the sink/source version reads. A
	// programmatic token may be passed on as a bearer there.
	case "AggregationSources",
		"ApiRootIndex", "ApiVersionIndex", "HealthCheck",
		"CreateSource", "UpdateSource", "ListSources", "ListDeletedSources",
		"GetSource", "GetSourceSettings", "UpdateSourceSettings", "TestSource",
		"SourceStatisticsClear", "RotateSourceSecret",
		"ListSourceVersions", "SourceVersionDetail", "RollbackSourceVersion",
		"GetSink", "GetSinkSettings", "ListSinks", "ListDeletedSinks",
		"SinkStatisticsTotal", "SinkStatisticsFiles", "SinkStatisticsClear",
		"ListSinkVersions", "SinkVersionDetail",
		"GetTask":
		return false
	default:
		// Fail closed: all sink endpoints that create, update, enable, disable,
		// undelete, change settings of, or roll back a sink, the source endpoints
		// that cascade to their sinks or delete the source subtree, and any
		// unknown method take the auth-bridge exchange.
		return true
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
		ctx = bridge.ContextWithCauseCredential(ctx, causeCredential(tokenStr))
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
