package service

import (
	"context"
	"strings"

	"github.com/dimfeld/httptreemux/v5"
	goa "goa.design/goa/v3/pkg"
	"goa.design/goa/v3/security"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	keboolaSinkBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// requiresStorageTokenExchange reports whether the goa endpoint mutates a
// Storage token for a Keboola table sink (tokenForSink/deleteToken), directly
// or via the source->sink cascade. Those endpoints persist a Storage token for
// the background execution of the sink, so a programmatic token must be
// exchanged via the auth-bridge there, never passed on as a bearer. The exception
// is a person with custom roles only, whose sinks run on authority records and
// who gets no stored token.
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
		methodCreateSource, methodUpdateSource, "ListSources", "ListDeletedSources",
		"GetSource", "GetSourceSettings", methodUpdateSourceSettings, "TestSource",
		methodSourceStatisticsClear, methodRotateSourceSecret,
		"ListSourceVersions", "SourceVersionDetail", methodRollbackSourceVersion,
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

// cascadesToSinks reports an endpoint of a source which acts on its sinks. A person with custom roles only calls it for
// a source without a sink.
func cascadesToSinks(method string) bool {
	switch method {
	case methodDeleteSource, methodDisableSource, methodEnableSource, methodUndeleteSource:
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
	method, _ := ctx.Value(goa.MethodKey).(string)
	if requiresStorageTokenExchange(method) {
		scopeOpts = append(scopeOpts, dependencies.ForceAuthBridgeExchange())
	}
	// With the check switched on a person who has custom roles only may manage sources. admit applies the rule of the
	// master token then, once the token detail is known.
	if pubReqScp.AuthzCheckEnabled() {
		scopeOpts = append(scopeOpts, dependencies.AllowNonMasterToken())
		// Their sinks run on records, so no operation of theirs needs a Storage token of a sink, and their own bearer
		// is what Storage judges.
		if cascadesToSinks(method) || (s.sinksOpen() && isSinkMethod(method)) {
			scopeOpts = append(scopeOpts, dependencies.BearerForCustomRolesOnly())
		}
	}
	prjReqScp, err := dependencies.NewProjectRequestScope(ctx, pubReqScp, tokenStr, scopeOpts...)
	if err != nil {
		return nil, err
	}

	token := prjReqScp.StorageAPIToken()
	ctx = context.WithValue(ctx, dependencies.AuthzSubjectCtxKey, dependencies.AuthzSubject(
		pubReqScp.Request(), token.ProjectID(), tokenStr, pubReqScp.AuthzTrustedProxies(),
	))
	ctx = keboolaSinkBridge.ContextWithRecordPerson(ctx, recordPerson(token, tokenStr))
	if pubReqScp.AuthzCheckEnabled() {
		granted, err := s.admit(ctx, pubReqScp, token, method)
		if err != nil {
			return nil, err
		}
		if granted {
			ctx = context.WithValue(ctx, authorizedCtxKey{}, true)
		}
	}
	ctx = context.WithValue(ctx, dependencies.ProjectRequestScopeCtxKey, prjReqScp)
	ctx = context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, prjReqScp.KeboolaProjectAPI())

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
