package service

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/task"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/mapper"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test/dummy"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// taskScope is what the operations of a source and their tasks read of a request.
type taskScope struct {
	dependencies.SourceRequestScope
	project dependencies.ProjectRequestScope
	token   keboola.Token
	key     key.SourceKey
}

// sourceOperation is one of the operations which must not reach a sink for a person with custom roles only.
type sourceOperation struct {
	name string
	// deleted means the operation runs over a deleted source.
	deleted bool
	// locksForAll means the operation takes the lock of the sinks for a role holder too.
	locksForAll bool
	call        func(context.Context, *service, taskScope) (*api.Task, error)
}

// onceClock runs a hook the first time the time is read.
type onceClock struct {
	clockwork.Clock
	hook func()
	once *sync.Once
}

func (s taskScope) StorageAPIToken() keboola.Token { return s.token }
func (s taskScope) SourceKey() key.SourceKey       { return s.key }
func (s taskScope) BranchKey() key.BranchKey       { return s.key.BranchKey }
func (s taskScope) Branch() definition.Branch      { return definition.Branch{BranchKey: s.key.BranchKey} }
func (s taskScope) ProjectID() keboola.ProjectID   { return s.key.ProjectID }
func (s taskScope) RequestUser() definition.By     { return definition.ByFromToken(keboola.Token{ID: "1"}) }

func (s taskScope) KeboolaProjectAPI() *keboola.AuthorizedAPI { return s.project.KeboolaProjectAPI() }
func (s taskScope) Clock() clockwork.Clock                    { return s.project.Clock() }

func sourceOperations() []sourceOperation {
	otlp := definition.SourceTypeOTLP
	return []sourceOperation{
		{name: "create over a deleted source", deleted: true, call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			id := d.key.SourceID
			return s.CreateSource(ctx, d, &api.CreateSourcePayload{SourceID: &id, Name: "again", Type: definition.SourceTypeHTTP})
		}},
		{name: "change of the type", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.UpdateSource(ctx, d, &api.UpdateSourcePayload{Type: &otlp})
		}},
		{name: "change of the settings", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.UpdateSourceSettings(ctx, d, &api.UpdateSourceSettingsPayload{})
		}},
		{name: "rotation", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			source, err := s.RotateSourceSecret(ctx, d, &api.RotateSourceSecretPayload{})
			if err != nil && source != nil {
				return nil, errors.New("an address is returned with a refusal")
			}
			return nil, err
		}},
		{name: "rollback", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.RollbackSourceVersion(ctx, d, &api.RollbackSourceVersionPayload{VersionNumber: 1})
		}},
		{name: "delete", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.DeleteSource(ctx, d, &api.DeleteSourcePayload{})
		}},
		{name: "cascade delete", locksForAll: true, call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.DeleteSource(ctx, d, &api.DeleteSourcePayload{Cascade: true})
		}},
		{name: "disable", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.DisableSource(ctx, d, &api.DisableSourcePayload{})
		}},
		{name: "enable", call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.EnableSource(ctx, d, &api.EnableSourcePayload{})
		}},
		{name: "undelete", deleted: true, call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
			return s.UndeleteSource(ctx, d, &api.UndeleteSourcePayload{})
		}},
	}
}

// A sink created after the first check and before the write is found by the second one, which shares the lock a new sink
// is created under. A role holder takes no lock: the operation ends while it is held.
func TestSourceOperations_ASinkCreatedMeanwhileIsFound(t *testing.T) {
	t.Parallel()

	for _, operation := range sourceOperations() {
		for _, person := range []bool{true, false} {
			if !person && operation.locksForAll {
				continue
			}
			name := operation.name + ", a role holder"
			if person {
				name = operation.name + ", custom roles only"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				raceWithNewSink(t, operation, person)
			})
		}
	}
}

// On a source without sinks a person with custom roles only completes every one of these writes.
func TestSourceOperations_CustomRolesWriteASourceWithoutSinks(t *testing.T) {
	t.Parallel()

	for _, operation := range sourceOperations() {
		t.Run(operation.name, func(t *testing.T) {
			t.Parallel()

			svc, d := lockedSource(t, operation, true)

			select {
			case got := <-start(context.WithValue(t.Context(), authorizedCtxKey{}, true), svc, d, operation):
				assert.Empty(t, got)
			case <-time.After(20 * time.Second):
				t.Fatal("the operation does not end")
			}
		})
	}
}

func (c onceClock) Now() time.Time {
	c.once.Do(c.hook)
	return c.Clock.Now()
}

// An update which keeps the type is not checked for sinks again, so it must not switch back a type which was changed
// after it was read: that gives the source a new secret.
func TestUpdateSource_CustomRolesSwitchNoTypeBack(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	sources := d.project.DefinitionRepository().Source()
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
	svc.clock = onceClock{Clock: svc.clock, once: &sync.Once{}, hook: func() {
		change := func(source definition.Source) (definition.Source, error) {
			source.Type, source.HTTP = definition.SourceTypeOTLP, nil
			source.OTLP = &definition.OTLPSource{Secret: strings.Repeat("o", 48)}
			return source, nil
		}
		assert.NoError(t, sources.Update(d.key, now, by, "change", change).Do(context.Background()).Err())
	}}

	http := definition.SourceTypeHTTP
	update := sourceOperation{call: func(ctx context.Context, s *service, d taskScope) (*api.Task, error) {
		return s.UpdateSource(ctx, d, &api.UpdateSourcePayload{Type: &http})
	}}
	select {
	case got := <-start(context.WithValue(t.Context(), authorizedCtxKey{}, true), svc, d, update):
		assert.Contains(t, strings.ToLower(got), "the type of the source has changed")
	case <-time.After(20 * time.Second):
		t.Fatal("the operation does not end")
	}
	source, err := sources.Get(d.key).Do(t.Context()).ResultOrErr()
	require.NoError(t, err)
	assert.Equal(t, definition.SourceTypeOTLP, source.Type, "the type stays as it was changed")
}

// lockedSource is a service over one HTTP source without sinks, deleted when the operation runs over a deleted one.
func lockedSource(t *testing.T, operation sourceOperation, person bool) (*service, taskScope) {
	t.Helper()

	project, mock := dependencies.NewMockedProjectRequestScope(t, t.Context())
	svc := &service{
		definition: project.DefinitionRepository(), mapper: mapper.New(project, mock.TestConfig()),
		locks: project.DistributedLockProvider(), tasks: project.TaskNode(), logger: project.Logger(),
		clock: project.Clock(), publicURL: project.APIPublicURL(),
	}
	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := project.Clock().Now()
	sinkKey := test.NewSinkKey()
	sources := project.DefinitionRepository().Source()
	branch := definition.Branch{BranchKey: sinkKey.BranchKey, IsDefault: true}
	require.NoError(t, project.DefinitionRepository().Branch().Create(&branch, now, by).Do(t.Context()).Err())
	source := test.NewHTTPSource(sinkKey.SourceKey)
	require.NoError(t, sources.Create(&source, now, by, "create").Do(t.Context()).Err())
	if operation.deleted {
		require.NoError(t, sources.SoftDelete(sinkKey.SourceKey, now, by).Do(t.Context()).Err())
	}

	token := guestMasterToken()
	if person {
		token = customRoleToken()
	}
	return svc, taskScope{project: project, token: token, key: sinkKey.SourceKey}
}

// start runs the operation and sends its outcome: the error of the call, or of the task which the call starts.
func start(ctx context.Context, svc *service, d taskScope, operation sourceOperation) <-chan string {
	outcome := make(chan string, 1)
	go func() {
		started, err := operation.call(ctx, svc, d)
		if err != nil {
			outcome <- err.Error()
			return
		}
		if started == nil {
			outcome <- ""
			return
		}
		taskKey := task.Key{ProjectID: d.ProjectID(), TaskID: started.TaskID}
		for {
			entity, err := svc.tasks.GetTask(taskKey).Do(ctx).ResultOrErr()
			switch {
			case err != nil:
				outcome <- err.Error()
				return
			case entity.IsFailed():
				outcome <- entity.UserError.Message
				return
			case entity.IsSuccessful():
				outcome <- ""
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return outcome
}

func raceWithNewSink(t *testing.T, operation sourceOperation, person bool) {
	t.Helper()

	svc, d := lockedSource(t, operation, person)
	project := d.project
	ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
	sinkKey := key.SinkKey{SourceKey: d.key, SinkID: test.NewSinkKey().SinkID}
	sources := project.DefinitionRepository().Source()
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), project.Clock().Now()

	lock := svc.locks.NewMutex(sinksLockName(sinkKey.SourceKey))
	require.NoError(t, lock.Lock(t.Context()))
	unlocked := false
	defer func() {
		if !unlocked {
			assert.NoError(t, lock.Unlock(context.Background()))
		}
	}()

	outcome := start(ctx, svc, d, operation)

	if !person {
		select {
		case got := <-outcome:
			assert.Empty(t, got)
		case <-time.After(20 * time.Second):
			t.Fatal("a role holder waits for the lock")
		}
		return
	}

	// The first check found no sink and the write waits for the lock.
	select {
	case got := <-outcome:
		t.Fatalf("ended while the lock is held: %q", got)
	case <-time.After(time.Second):
	}
	if operation.deleted {
		require.NoError(t, sources.Undelete(sinkKey.SourceKey, now, by).Do(t.Context()).Err())
	}
	sink := dummy.NewSink(sinkKey)
	require.NoError(t, project.DefinitionRepository().Sink().Create(&sink, now, by, "create").Do(t.Context()).Err())
	if operation.deleted {
		require.NoError(t, sources.SoftDelete(sinkKey.SourceKey, now, by).Do(t.Context()).Err())
	}
	require.NoError(t, lock.Unlock(t.Context()))
	unlocked = true

	select {
	case got := <-outcome:
		assert.Contains(t, strings.ToLower(got), "of a source with sinks needs a role in the project")
	case <-time.After(20 * time.Second):
		t.Fatal("the operation does not end")
	}
}
