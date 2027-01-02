package service

import (
	"context"
	"fmt"
	"net/http"
	"slices"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/iterator"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// Goa methods of sources which more than one classification names.
const (
	methodCreateSource          = "CreateSource"
	methodUpdateSource          = "UpdateSource"
	methodUpdateSourceSettings  = "UpdateSourceSettings"
	methodRotateSourceSecret    = "RotateSourceSecret"
	methodRollbackSourceVersion = "RollbackSourceVersion"
	methodDeleteSource          = "DeleteSource"
	methodDisableSource         = "DisableSource"
	methodEnableSource          = "EnableSource"
	methodUndeleteSource        = "UndeleteSource"
	methodSourceStatisticsClear = "SourceStatisticsClear"

	// featureProtectedDefaultBranch is the project feature of a protected default branch.
	featureProtectedDefaultBranch = "protected-default-branch"
)

// authorizedCtxKey marks a request whose right Connection has already granted, so it is not asked again.
type authorizedCtxKey struct{}

// credentialRefusedError is the answer for a credential which Connection does not accept.
type credentialRefusedError struct{}

func (credentialRefusedError) Error() string     { return "the token is not accepted" }
func (credentialRefusedError) ErrorName() string { return "unauthorized" }
func (credentialRefusedError) StatusCode() int   { return http.StatusUnauthorized }

// opensToCustomRoles lists the endpoints of sources. It is fail-closed: every endpoint of a sink and every unknown one is
// refused. What an open endpoint reaches of the sinks of its source is refused or left out in the operation:
// DeleteSource, DisableSource, EnableSource, UndeleteSource and SourceStatisticsClear act on them, UpdateSourceSettings
// and RollbackSourceVersion change their defaults, RotateSourceSecret and UpdateSource with another type change the
// address records reach them by, and CreateSource over a deleted source takes it over. TestSource and AggregationSources
// show them. A deleted sink counts in all of them but TestSource, which shows nothing of it.
func opensToCustomRoles(method string) bool {
	switch method {
	case "ListSources", "ListDeletedSources", "GetSource", "GetSourceSettings", "TestSource", "ListSourceVersions",
		"SourceVersionDetail", "GetTask", "AggregationSources", methodCreateSource, methodUpdateSource,
		methodUpdateSourceSettings, methodRotateSourceSecret, methodRollbackSourceVersion, methodDeleteSource,
		methodDisableSource, methodEnableSource, methodUndeleteSource, methodSourceStatisticsClear:
		return true
	default:
		return false
	}
}

// announcesByEvent lists the endpoints which announce their change of a source by an event.
func announcesByEvent(method string) bool {
	return method == methodCreateSource || cascadesToSinks(method)
}

// isWrite lists the endpoints which create, change or delete a source or a sink, the ones which call authorizeWrite.
func isWrite(method string) bool {
	switch method {
	case methodCreateSource, methodUpdateSource, methodDeleteSource, methodUpdateSourceSettings, methodSourceStatisticsClear,
		methodDisableSource, methodEnableSource, methodRotateSourceSecret, methodUndeleteSource, methodRollbackSourceVersion,
		"CreateSink", "UpdateSink", "DeleteSink", "UpdateSinkSettings", "SinkStatisticsClear", "DisableSink",
		"EnableSink", "UndeleteSink", "RollbackSinkVersion":
		return true
	default:
		return false
	}
}

// admit applies the rule of the master token to a request whose project scope was built without it, and asks
// Connection in an enforced project before anything of the request is read or stored, the record of its branch
// included. A master token passes to reads, a change of it is asked here. A person with custom roles only passes to
// the endpoints of sources, where Connection decides. It reports whether the right has been granted.
func (s *service) admit(
	ctx context.Context, pubReqScp dependencies.PublicRequestScope, token keboola.Token, method string,
) (bool, error) {
	enforced := kbauthz.StageOf(token.Owner.Features) == kbauthz.StageEnforced
	if token.IsMaster {
		// Elsewhere the rule of the service decides, in the operation.
		if !enforced || !isWrite(method) {
			return false, nil
		}
		if err := authorize(ctx, pubReqScp, token, s.adminError); err != nil {
			return false, err
		}
		return true, nil
	}
	// Outside an enforced project there is no answer to decide with.
	if !token.IsCustomRoleToken || !enforced {
		return false, commonDeps.MasterTokenRequiredError{}
	}

	// A change of a source is announced by an event, which platform telemetry reads. Connection does not take the event
	// from custom roles in a project with a protected default branch, and Stream works there only.
	if announcesByEvent(method) && slices.Contains(token.Owner.Features, featureProtectedDefaultBranch) {
		return false, svcerrors.NewForbiddenError(errors.New(
			"custom roles cannot create, delete, undelete, disable or enable a source in a project with a protected default branch",
		))
	}

	if !opensToCustomRoles(method) && (!s.sinksOpen() || !isSinkMethod(method)) {
		return false, svcerrors.NewForbiddenError(errors.New(
			"custom roles allow to manage sources only, sinks need a role in the project",
		))
	}

	if err := authorize(ctx, pubReqScp, token, errors.New("you are not allowed to manage sources")); err != nil {
		return false, err
	}
	return true, nil
}

// isCustomRolesOnly reports a person who has custom roles only: a token of them which is no master token.
func isCustomRolesOnly(token keboola.Token) bool {
	return token.IsCustomRoleToken && !token.IsMaster
}

// hidesAddress reports a source whose address is kept from the token. The address holds the secret which lets records
// into the sinks of the source, a deleted one too, so a person with custom roles only reads it while there is no sink,
// or, with sinks open to them, while they may write into the bucket of every one.
func (s *service) hidesAddress(ctx context.Context, token keboola.Token, source key.SourceKey) (bool, error) {
	if !isCustomRolesOnly(token) {
		return false, nil
	}
	if !s.sinksOpen() {
		return s.hasSinks(ctx, source)
	}
	sinks, err := s.ownedSinks(ctx, source)
	if err != nil {
		return false, err
	}
	// Anything but a yes hides the address.
	return s.checkSinks(ctx, source.BranchKey, records.OperationUse, sinks...) != nil, nil
}

// hideSinkAddresses removes from the answer every address which hidesAddress keeps from the token. branch is the branch
// of the sources.
func (s *service) hideSinkAddresses(
	ctx context.Context, token keboola.Token, branch key.BranchKey, sources ...*api.Source,
) error {
	for _, source := range sources {
		hidden, err := s.hidesAddress(ctx, token, key.SourceKey{BranchKey: branch, SourceID: source.SourceID})
		if err != nil {
			return err
		}
		if hidden {
			source.HTTP, source.Otlp = nil, nil
		}
	}

	return nil
}

// refuseCustomRolesWithSinks refuses a person with custom roles only an operation on a source which reaches its sinks,
// unless sinks are open to them and Connection gives them every one.
// change names the operation in the error.
func (s *service) refuseCustomRolesWithSinks(
	ctx context.Context, token keboola.Token, source key.SourceKey, change string,
) error {
	if !isCustomRolesOnly(token) {
		return nil
	}

	if s.sinksOpen() {
		sinks, err := s.ownedSinks(ctx, source)
		if err != nil {
			return err
		}
		operation := records.OperationUse
		switch change {
		case "a delete":
			operation = records.OperationDelete
		case "a disable":
			operation = records.OperationDisable
		}
		return s.checkSinks(ctx, source.BranchKey, operation, sinks...)
	}

	fed, err := s.hasSinks(ctx, source)
	if err != nil {
		return err
	}
	if fed {
		return svcerrors.NewForbiddenError(errors.Errorf(
			"custom roles allow to manage sources only, %s of a source with sinks needs a role in the project", change,
		))
	}
	return nil
}

// hasSinks reports a source which has a sink. A deleted one counts: an undelete brings it back under the same address.
func (s *service) hasSinks(ctx context.Context, source key.SourceKey) (bool, error) {
	count := s.definition.Sink().CountWithDeleted(source).Do(ctx)
	if err := count.Err(); err != nil {
		return false, err
	}
	return count.Result() > 0, nil
}

// ownedSinks lists the sinks of a source, the deleted ones too.
// Every page of both lists is read at one revision: a sink which is deleted or undeleted meanwhile is in one of them.
func (s *service) ownedSinks(ctx context.Context, source key.SourceKey) ([]definition.Sink, error) {
	// An iterator takes the revision of each next page from the page before, so the revision is taken up front.
	count := s.definition.Sink().List(source).CountAll().Do(ctx)
	if err := count.Err(); err != nil {
		return nil, err
	}
	revision := iterator.WithRev(count.Header().Revision)

	live, err := s.definition.Sink().List(source, revision).Do(ctx).All()
	if err != nil {
		return nil, err
	}
	deleted, err := s.definition.Sink().ListDeleted(source, revision).Do(ctx).All()
	if err != nil {
		return nil, err
	}
	return append(live, deleted...), nil
}

// sinksLockName is the lock of the sinks of a source.
func sinksLockName(source key.SourceKey) string {
	return fmt.Sprintf("api.source.sinks.%s", source)
}

// withSinksLock runs a change of a source or of one of its sinks under the lock of the sinks of the source. Every such
// change takes it and requires it in its write, so what is checked under it stays so until the write. A task holds its
// own lock already and nobody waits for one of those, so this is the only lock a change waits for.
func (s *service) withSinksLock(ctx context.Context, source key.SourceKey, change func(*etcdop.Mutex) error) error {
	lock := s.locks.NewMutex(sinksLockName(source))
	if err := lock.Lock(ctx); err != nil {
		return err
	}
	defer func() {
		if err := lock.Unlock(context.WithoutCancel(ctx)); err != nil {
			s.logger.Warnf(ctx, "cannot unlock lock %q: %s", lock.Key(), err)
		}
	}()

	return change(lock)
}

// writeSource writes a source. change names an operation which must not reach a sink, empty for any other. For a person
// with custom roles only such an operation is checked once more under the lock of the sinks.
func (s *service) writeSource(
	ctx context.Context,
	token keboola.Token,
	source key.SourceKey,
	change string,
	write *op.AtomicOp[definition.Source],
	sinkRecords ...sinkRecordsOfWrite,
) (result definition.Source, err error) {
	err = s.withSinksLock(ctx, source, func(lock *etcdop.Mutex) error {
		if change != "" {
			if err := s.refuseCustomRolesWithSinks(ctx, token, source, change); err != nil {
				return err
			}
		}
		run := func(ctx context.Context) error {
			result, err = write.RequireLock(lock).Do(ctx).ResultOrErr()
			return err
		}
		// at most one: the sinks the write opens files for
		for _, needed := range sinkRecords {
			return s.withSinkRecords(ctx, needed.api, needed.changes, run)
		}
		return run(ctx)
	})
	return result, err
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
		return credentialRefusedError{}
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
