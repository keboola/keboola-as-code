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

// sourceAccess says what an endpoint is for a person who has custom roles only.
type sourceAccess int

const (
	// accessRefused is every endpoint which reads or changes a sink, its statistics included, also through its source,
	// and every unknown one. TestSource, which shows the sinks of its source, refuses in the operation.
	accessRefused sourceAccess = iota
	// accessRead reads sources or the task of a change. The right to manage sources is asked before it.
	accessRead
	// accessWrite changes a source and no sink. The operation itself asks, see authorizeWrite.
	accessWrite
)

// methodCreateSource is the goa method which creates a source.
const methodCreateSource = "CreateSource"

// featureProtectedDefaultBranch is the project feature of a protected default branch.
const featureProtectedDefaultBranch = "protected-default-branch"

// customRoleAccess is fail-closed: a method which is not listed is refused.
func customRoleAccess(method string) sourceAccess {
	switch method {
	case "ListSources", "ListDeletedSources", "GetSource", "GetSourceSettings", "TestSource",
		"ListSourceVersions", "SourceVersionDetail", "GetTask":
		return accessRead
	case methodCreateSource, "UpdateSource", "UpdateSourceSettings", "RotateSourceSecret", "RollbackSourceVersion":
		return accessWrite
	default:
		return accessRefused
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

	switch customRoleAccess(method) {
	case accessRead:
		return authorize(ctx, pubReqScp, token, errors.New("you are not allowed to manage sources"))
	case accessWrite:
		return nil
	default:
		return svcerrors.NewForbiddenError(errors.New(
			"custom roles allow to manage sources only, sinks need a role in the project",
		))
	}
}

// authorizeWrite decides whether the request may create, change or delete a source or a sink.
func (s *service) authorizeWrite(ctx context.Context, d dependencies.ProjectRequestScope) error {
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
