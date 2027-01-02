package service

import (
	"context"
	"testing"
	"time"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/task"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test/dummy"
)

// sinkScope is what the operations of a sink and their tasks read of a request.
type sinkScope struct {
	taskScope
	sink key.SinkKey
}

func (s sinkScope) SinkKey() key.SinkKey { return s.sink }

// A change of a sink waits for the lock under which the sinks of its source are checked and changed.
func TestSinkOperations_WaitForTheLockOfTheSinks(t *testing.T) {
	t.Parallel()

	operations := map[string]func(context.Context, *service, sinkScope) (*api.Task, error){
		"delete": func(ctx context.Context, s *service, d sinkScope) (*api.Task, error) {
			return s.DeleteSink(ctx, d, &api.DeleteSinkPayload{})
		},
		"disable": func(ctx context.Context, s *service, d sinkScope) (*api.Task, error) {
			return s.DisableSink(ctx, d, &api.DisableSinkPayload{})
		},
		"enable": func(ctx context.Context, s *service, d sinkScope) (*api.Task, error) {
			return s.EnableSink(ctx, d, &api.EnableSinkPayload{})
		},
		"rollback": func(ctx context.Context, s *service, d sinkScope) (*api.Task, error) {
			return s.RollbackSinkVersion(ctx, d, &api.RollbackSinkVersionPayload{VersionNumber: 1})
		},
		"change of the settings": func(ctx context.Context, s *service, d sinkScope) (*api.Task, error) {
			return s.UpdateSinkSettings(ctx, d, &api.UpdateSinkSettingsPayload{})
		},
	}

	for name, call := range operations {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			svc, source := lockedSource(t, sourceOperation{}, false)
			sinkKey := key.SinkKey{SourceKey: source.key, SinkID: test.NewSinkKey().SinkID}
			sink := dummy.NewSink(sinkKey)
			by, now := definition.ByFromToken(keboola.Token{ID: "1"}), source.project.Clock().Now()
			sinks := source.project.DefinitionRepository().Sink()
			require.NoError(t, sinks.Create(&sink, now, by, "create").Do(t.Context()).Err())
			d := sinkScope{taskScope: source, sink: sinkKey}

			lock := svc.locks.NewMutex(sinksLockName(source.key))
			require.NoError(t, lock.Lock(t.Context()))
			ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
			started, err := call(ctx, svc, d)
			require.NoError(t, err)
			taskKey := task.Key{ProjectID: source.ProjectID(), TaskID: started.TaskID}
			get := func() (task.Task, error) { return svc.tasks.GetTask(taskKey).Do(t.Context()).ResultOrErr() }

			time.Sleep(time.Second)
			entity, err := get()
			require.NoError(t, err)
			assert.True(t, entity.IsProcessing(), "the task ended while the lock is held")

			require.NoError(t, lock.Unlock(t.Context()))
			assert.EventuallyWithT(t, func(c *assert.CollectT) {
				entity, err := get()
				if assert.NoError(c, err) {
					assert.True(c, entity.IsSuccessful())
				}
			}, 20*time.Second, 20*time.Millisecond)
		})
	}
}
