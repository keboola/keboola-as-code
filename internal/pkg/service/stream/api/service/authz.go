package service

import (
	"context"
	"net/http"
	"slices"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// methodCreateSource is the goa method which creates a source.
const methodCreateSource = "CreateSource"

// featureProtectedDefaultBranch is the project feature of a protected default branch.
const featureProtectedDefaultBranch = "protected-default-branch"

// authorizedCtxKey marks a request whose right to manage sources Connection has already granted.
type authorizedCtxKey struct{}

// opensToCustomRoles lists the endpoints of sources which touch no sink. It is fail-closed: every endpoint which reads
// or changes a sink, its statistics included, also through its source, and every unknown one is refused. TestSource,
// which shows the sinks of its source, refuses in the operation.
func opensToCustomRoles(method string) bool {
	switch method {
	case "ListSources", "ListDeletedSources", "GetSource", "GetSourceSettings", "TestSource", "ListSourceVersions",
		"SourceVersionDetail", "GetTask", methodCreateSource, "UpdateSource", "UpdateSourceSettings",
		"RotateSourceSecret", "RollbackSourceVersion":
		return true
	default:
		return false
	}
}

// admit applies the rule of the master token to a request whose project scope was built without it. A master token
// passes. A person with custom roles only passes to the endpoints of sources, where Connection decides.
func (s *service) admit(
	ctx context.Context, pubReqScp dependencies.PublicRequestScope, token keboola.Token, method string,
) error {
	if token.IsMaster {
		return nil
	}
	// Outside an enforced project there is no answer to decide with.
	if !token.IsCustomRoleToken || kbauthz.StageOf(token.Owner.Features) != kbauthz.StageEnforced {
		return commonDeps.MasterTokenRequiredError{}
	}

	// A new source is announced by an event, which platform telemetry reads. Connection does not take the event from
	// custom roles in a project with a protected default branch, and Stream works there only.
	if method == methodCreateSource && slices.Contains(token.Owner.Features, featureProtectedDefaultBranch) {
		return svcerrors.NewForbiddenError(errors.New(
			"custom roles cannot create a source in a project with a protected default branch",
		))
	}

	if !opensToCustomRoles(method) {
		return svcerrors.NewForbiddenError(errors.New(
			"custom roles allow to manage sources only, sinks need a role in the project",
		))
	}

	// Asked before anything of the request is read or stored, the record of its branch included.
	return authorize(ctx, pubReqScp, token, errors.New("you are not allowed to manage sources"))
}

// authorizeWrite decides whether the request may create, change or delete a source or a sink.
func (s *service) authorizeWrite(ctx context.Context, d dependencies.ProjectRequestScope) error {
	if authorized, _ := ctx.Value(authorizedCtxKey{}).(bool); authorized {
		return nil
	}
	return authorize(ctx, d, d.StorageAPIToken(), s.adminError)
}

// authorize asks for stream:source:manage by the authorization stage of the project. byRule is the refusal of the rule
// of the service, which is what canWrite says.
func authorize(ctx context.Context, d dependencies.PublicRequestScope, token keboola.Token, byRule error) error {
	// Without a subject there is nothing to ask about, which is no answer where Connection decides.
	subject, _ := ctx.Value(dependencies.AuthzSubjectCtxKey).(kbauthz.Subject)

	decisions, err := d.AuthzCheck().Decide(ctx, kbauthz.Question{
		ProjectFeatures: token.Owner.Features,
		Subject:         subject,
		Checks:          []kbauthz.Check{{Action: kbauthz.ActionStreamSourceManage}},
		Rule:            func(kbauthz.Check) bool { return canWrite(token) },
	})
	switch {
	case errors.Is(err, kbauthz.ErrSubjectInvalid):
		return svcerrors.WrapWithStatusCode(errors.New("the token is not accepted"), http.StatusUnauthorized)
	case err != nil && ctx.Err() != nil:
		// The caller left or the deadline of the request passed, which is no fault of the check.
		return ctx.Err()
	case err != nil:
		d.Logger().Errorf(ctx, "authorization check failed: %s", err)
		return svcerrors.WrapWithStatusCode(errors.New("authorization cannot be checked"), http.StatusServiceUnavailable)
	}

	// One check was asked, so there is one decision.
	if decision := decisions[0]; !decision.Allowed {
		if decision.Source == kbauthz.SourceConnection {
			d.Logger().Infof(ctx, "managing streams is denied by %q", decision.DeniedBy)
			return svcerrors.NewForbiddenError(errors.New("you are not allowed to manage streams"))
		}
		return svcerrors.NewForbiddenError(byRule)
	}

	return nil
}
