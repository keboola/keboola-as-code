package service

import (
	"context"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/aggregation/repository"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

// aggregationScope is what the aggregation of sources reads of a request.
type aggregationScope struct {
	dependencies.BranchRequestScope
	task taskScope
}

func (s aggregationScope) StorageAPIToken() keboola.Token { return s.task.token }
func (s aggregationScope) BranchKey() key.BranchKey       { return s.task.key.BranchKey }

func (s aggregationScope) AggregationRepository() *repository.Repository {
	return s.task.project.AggregationRepository()
}

// A person with custom roles only reaches no sink by an operation which cascades to them, nor by a clear of the
// statistics. A deleted sink counts, and a master token is not limited.
func TestSourceCascade_CustomRolesReachNoSink(t *testing.T) {
	t.Parallel()

	operations := []struct {
		name    string
		deleted bool
		change  string
		call    func(context.Context, *service, startStub) error
	}{
		{name: "delete", change: "a delete", call: func(ctx context.Context, s *service, d startStub) error {
			_, err := s.DeleteSource(ctx, d, &api.DeleteSourcePayload{})
			return err
		}},
		{name: "cascade delete", change: "a delete", call: func(ctx context.Context, s *service, d startStub) error {
			_, err := s.DeleteSource(ctx, d, &api.DeleteSourcePayload{Cascade: true})
			return err
		}},
		{name: "disable", change: "a disable", call: func(ctx context.Context, s *service, d startStub) error {
			_, err := s.DisableSource(ctx, d, &api.DisableSourcePayload{})
			return err
		}},
		{name: "enable", change: "an enable", call: func(ctx context.Context, s *service, d startStub) error {
			_, err := s.EnableSource(ctx, d, &api.EnableSourcePayload{})
			return err
		}},
		{name: "undelete", deleted: true, change: "an undelete", call: func(ctx context.Context, s *service, d startStub) error {
			_, err := s.UndeleteSource(ctx, d, &api.UndeleteSourcePayload{})
			return err
		}},
	}

	for _, operation := range operations {
		for _, sinkDeleted := range []bool{false, true} {
			name := operation.name + ", a live sink"
			if sinkDeleted {
				name = operation.name + ", a deleted sink"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				svc, sourceKey, apiScp := sourceWithSink(t)
				by := definition.ByFromToken(keboola.Token{ID: "1"})
				now := apiScp.Clock().Now()
				if sinkDeleted {
					sinks, err := svc.definition.Sink().List(sourceKey).Do(t.Context()).All()
					require.NoError(t, err)
					require.Len(t, sinks, 1)
					require.NoError(t, apiScp.DefinitionRepository().Sink().SoftDelete(sinks[0].SinkKey, now, by).Do(t.Context()).Err())
				}
				if operation.deleted {
					require.NoError(t, apiScp.DefinitionRepository().Source().SoftDelete(sourceKey, now, by).Do(t.Context()).Err())
				}
				ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
				call := func(token keboola.Token) error {
					d := startStub{sourceScope{token: token, key: sourceKey}}
					return callUntilTask(func() error { return operation.call(ctx, svc, d) })
				}

				err := call(customRoleToken())
				require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
				require.ErrorContains(t, err, operation.change+" of a source with sinks needs a role in the project")

				require.ErrorIs(t, call(guestMasterToken()), errTaskStart)
			})
		}
	}
}

func TestSourceStatisticsClear_CustomRolesReachNoSink(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
	require.NoError(t, svc.SourceStatisticsClear(ctx, d, &api.SourceStatisticsClearPayload{}), "a source without sinks")

	sinkOf(t, d)
	err := svc.SourceStatisticsClear(ctx, d, &api.SourceStatisticsClearPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	require.ErrorContains(t, err, "a clear of the statistics of a source with sinks")
}

// The aggregation carries the sinks of every source and its address, whose secret lets records into them.
func TestAggregationSources_CustomRolesReadNoSink(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	payload := &api.AggregationSourcesPayload{Limit: 10}
	branch := aggregationScope{task: d}

	res, err := svc.AggregationSources(t.Context(), branch, payload)
	require.NoError(t, err)
	require.Len(t, res.Sources, 1)
	assert.NotNil(t, res.Sources[0].HTTP, "a source without sinks keeps its address")

	sinkOf(t, d)
	res, err = svc.AggregationSources(t.Context(), branch, payload)
	require.NoError(t, err)
	require.Len(t, res.Sources, 1)
	assert.Nil(t, res.Sources[0].HTTP)
	assert.Nil(t, res.Sources[0].Otlp)
	assert.Empty(t, res.Sources[0].Sinks)
}
