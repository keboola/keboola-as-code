package service

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/task"
	aggregationRepo "github.com/keboola/keboola-as-code/internal/pkg/service/stream/aggregation/repository"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/mapper"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	keboolaSinkBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	bridgeTest "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
)

// checkingConnection refuses whatever names a table of the bucket in.c-foreign.
type checkingConnection struct {
	lock    sync.Mutex
	asked   []string
	records int
	// onCheck runs after a check which passed.
	onCheck func(records.Operation)
}

func (c *checkingConnection) ask(what string, tableIDs ...string) error {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.asked = append(c.asked, what+" "+strings.Join(tableIDs, ","))
	if slices.ContainsFunc(tableIDs, func(id string) bool { return strings.HasPrefix(id, "in.c-foreign.") }) {
		return &records.Error{StatusCode: http.StatusForbidden}
	}
	return nil
}

func (c *checkingConnection) taken() []string {
	c.lock.Lock()
	defer c.lock.Unlock()
	out := c.asked
	c.asked = nil
	return out
}

func (c *checkingConnection) Check(
	_ context.Context, _, _ int, tableIDs []string, operation records.Operation, _ records.Proof,
) error {
	err := c.ask("check"+string(operation), tableIDs...)
	if err == nil && c.onCheck != nil {
		c.onCheck(operation)
	}
	return err
}

func (c *checkingConnection) Create(_ context.Context, request records.CreateRequest, _ records.Proof) (records.Record, error) {
	if err := c.ask("record", request.TableID); err != nil {
		return records.Record{}, err
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	c.records++
	return records.Record{ID: c.records}, nil
}

func (c *checkingConnection) Revoke(context.Context, int) error { return nil }

func (c *checkingConnection) RetireOldToken(context.Context, int, string, string, string) error {
	return nil
}

func (c *checkingConnection) ListAll(context.Context, int, int) ([]records.Record, error) {
	return nil, nil
}

func (c *checkingConnection) Mint(_ context.Context, _, recordID int) (records.Token, error) {
	return records.Token{TokenID: strconv.Itoa(recordID), Token: "minted", Expires: time.Now().Add(1000000 * time.Hour)}, nil
}

// sourceWithSinks is sinkScope where a list reads it.
type sourceWithSinks struct{ sinkScope }

// branchWithSinks is sinkScope where the aggregation of a branch reads it.
type branchWithSinks struct {
	sinkScope
	aggregation *aggregationRepo.Repository
}

func (s branchWithSinks) AggregationRepository() *aggregationRepo.Repository { return s.aggregation }

// testedSource is sinkScope where the test of a source reads it.
type testedSource struct {
	sinkScope
	request *http.Request
}

func (s testedSource) Request() *http.Request { return s.request }

// A person with custom roles only is asked about at Connection for every write of a sink, about the table it writes
// into too, and reads the sinks of the buckets their own Storage API lists. Nobody else is asked about.
func TestSinks_CustomRoles(t *testing.T) {
	t.Parallel()

	project, mock := dependencies.NewMockedProjectRequestScope(t, t.Context())
	svc := &service{
		definition: project.DefinitionRepository(), mapper: mapper.New(project, mock.TestConfig()),
		locks: project.DistributedLockProvider(), tasks: project.TaskNode(), logger: project.Logger(),
		sinks: project.KeboolaSinkBridge(), clock: project.Clock(), publicURL: project.APIPublicURL(),
	}
	connection := &checkingConnection{}
	svc.sinks.UseSinkRecords(connection, records.NewProvider(connection, project.Clock(), time.Hour), mock.KeboolaPublicAPI())
	require.True(t, svc.sinksOpen())
	for _, method := range []string{"CreateSink", "GetSink", "ListSinks", "DeleteSink"} {
		assert.True(t, isSinkMethod(method), method)
		assert.False(t, opensToCustomRoles(method), method)
	}

	transport := mock.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, transport)
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	bridgeTest.MockFileStorageAPICalls(t, project.Clock(), transport)
	// a refused record takes the bucket and the table made for it away
	transport.RegisterResponder(http.MethodDelete, `=~/v2/storage/branch/[0-9]+/(buckets|tables)/`,
		httpmock.NewStringResponder(http.StatusNoContent, ""))
	session, err := concurrency.NewSession(mock.TestEtcdClient())
	require.NoError(t, err)
	defer func() { require.NoError(t, session.Close()) }()
	test.RegisterWriterVolumes(t, t.Context(), project.StorageRepository().Volume(), session, 1)

	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := func() time.Time { return project.Clock().Now() }
	sourceKey := test.NewSinkKey().SourceKey
	branch := definition.Branch{BranchKey: sourceKey.BranchKey, IsDefault: true}
	require.NoError(t, project.DefinitionRepository().Branch().Create(&branch, now(), by).Do(t.Context()).Err())
	httpSource := test.NewHTTPSource(sourceKey)
	require.NoError(t, project.DefinitionRepository().Source().Create(&httpSource, now(), by, "create").Do(t.Context()).Err())
	source := taskScope{project: project, token: customRoleToken(), key: sourceKey}

	// what a write of a sink needs of its context, as a task has it
	apiContext := func() context.Context {
		ctx := context.WithValue(t.Context(), dependencies.KeboolaProjectAPICtxKey, project.KeboolaProjectAPI())
		return rollback.ContextWith(ctx, rollback.New(project.Logger()))
	}
	sinks := project.DefinitionRepository().Sink()
	newSink := func(sinkID key.SinkID, table string) key.SinkKey {
		sink := test.NewKeboolaTableSink(key.SinkKey{SourceKey: sourceKey, SinkID: sinkID})
		sink.Table.Keboola.TableID = keboola.MustParseTableID(table)
		require.NoError(t, sinks.Create(&sink, now(), by, "create").Do(apiContext()).Err())
		return sink.SinkKey
	}
	sinkKey := newSink("my-sink", "in.c-own.clicks")
	stored := func() definition.Sink {
		entity, err := sinks.Get(sinkKey).Do(t.Context()).ResultOrErr()
		require.NoError(t, err)
		return entity
	}

	d := sinkScope{taskScope: source, sink: sinkKey}
	person := keboolaSinkBridge.RecordPerson{CustomOnly: true, Proof: records.Proof{Bearer: "kbc_pat_person"}}
	ctx := context.WithValue(keboolaSinkBridge.ContextWithRecordPerson(t.Context(), person), authorizedCtxKey{}, true)
	ctx = context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, project.KeboolaProjectAPI())
	outcome := func(started *api.Task, err error) string {
		require.NoError(t, err)
		taskKey := task.Key{ProjectID: source.ProjectID(), TaskID: started.TaskID}
		var message string
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			entity, err := svc.tasks.GetTask(taskKey).Do(t.Context()).ResultOrErr()
			require.NoError(c, err)
			require.False(c, entity.IsProcessing())
			if entity.IsFailed() {
				message = entity.UserError.Message
			}
		}, 20*time.Second, 20*time.Millisecond)
		return message
	}
	retarget := func(table string) *api.UpdateSinkPayload {
		return &api.UpdateSinkPayload{Table: &api.TableSinkUpdate{TableID: new(api.TableID(table))}}
	}

	// A stored-token sink moves to a record when such a person changes it, and its new bucket is Connection's to give.
	assert.Contains(t, outcome(svc.UpdateSink(ctx, d, retarget("in.c-foreign.clicks"))), "not allowed to manage this sink")
	assert.Equal(t, []string{"check in.c-own.clicks", "record in.c-foreign.clicks"}, connection.taken())
	assert.Equal(t, "in.c-own.clicks", stored().Table.Keboola.TableID.String())

	assert.Empty(t, outcome(svc.UpdateSink(ctx, d, retarget("in.c-own.views"))))
	assert.Equal(t, []string{"check in.c-own.clicks,in.c-own.views", "record in.c-own.views"}, connection.taken())

	assert.Empty(t, outcome(svc.DisableSink(ctx, d, &api.DisableSinkPayload{})))
	assert.Equal(t, []string{"checkdisable in.c-own.views"}, connection.taken())

	// A change of a stopped sink opens a file, so it gets a record too, and the table is asked about.
	assert.Contains(t, outcome(svc.UpdateSink(ctx, d, retarget("in.c-foreign.clicks"))), "not allowed to manage this sink")
	assert.Equal(t, []string{"check in.c-own.views", "record in.c-foreign.clicks"}, connection.taken())
	assert.Empty(t, outcome(svc.UpdateSink(ctx, d, retarget("in.c-own.other"))))
	assert.Equal(t, []string{"check in.c-own.other,in.c-own.views", "record in.c-own.other"}, connection.taken())

	assert.Empty(t, outcome(svc.DeleteSink(ctx, d, &api.DeleteSinkPayload{})))
	assert.Equal(t, []string{"checkdelete in.c-own.other"}, connection.taken())

	// A stopped sink comes back with a file, so with a new record, and stays stopped.
	assert.Empty(t, outcome(svc.UndeleteSink(ctx, d, &api.UndeleteSinkPayload{})))
	assert.Equal(t, []string{"record in.c-own.other"}, connection.taken())
	stopped := stored()
	assert.False(t, stopped.IsEnabled())

	// Stopping what is stopped, and deleting and bringing back what was just stopped, work as for a stored token.
	assert.Empty(t, outcome(svc.EnableSink(ctx, d, &api.EnableSinkPayload{})))
	assert.Empty(t, outcome(svc.DisableSink(ctx, d, &api.DisableSinkPayload{})))
	assert.Empty(t, outcome(svc.DisableSink(ctx, d, &api.DisableSinkPayload{})))
	assert.Empty(t, outcome(svc.DeleteSink(ctx, d, &api.DeleteSinkPayload{})))
	assert.Empty(t, outcome(svc.UndeleteSink(ctx, d, &api.UndeleteSinkPayload{})))
	assert.Empty(t, outcome(svc.EnableSink(ctx, d, &api.EnableSinkPayload{})))
	connection.taken()

	// An operation of the source asks about the sinks, deleted ones too; the address is shown when every one passes.
	hidden, err := svc.hidesAddress(ctx, customRoleToken(), sourceKey)
	require.NoError(t, err)
	assert.False(t, hidden)
	foreign := newSink("foreign", "in.c-foreign.clicks")
	require.NoError(t, sinks.SoftDelete(foreign, now(), by).Do(apiContext()).Err())
	connection.taken()
	hidden, err = svc.hidesAddress(ctx, customRoleToken(), sourceKey)
	require.NoError(t, err)
	assert.True(t, hidden)
	require.ErrorAs(t, svc.refuseCustomRolesWithSinks(ctx, customRoleToken(), sourceKey, "a delete"), &svcerrors.ForbiddenError{})
	assert.Equal(t, []string{"check in.c-foreign.clicks,in.c-own.other", "checkdelete in.c-foreign.clicks,in.c-own.other"}, connection.taken())

	// A list and a read show the sinks of the listed buckets only.
	transport.RegisterResponder(http.MethodGet, fmt.Sprintf("https://connection.keboola.local/v2/storage/branch/%d/buckets", sourceKey.BranchID),
		httpmock.NewJsonResponderOrPanic(http.StatusOK, []map[string]string{{"id": "in.c-own"}}))
	require.NoError(t, sinks.Undelete(foreign, now(), by).Do(apiContext()).Err())
	list, err := svc.ListSinks(ctx, sourceWithSinks{d}, &api.ListSinksPayload{Limit: 100})
	require.NoError(t, err)
	require.Len(t, list.Sinks, 1)
	assert.Equal(t, sinkKey.SinkID, list.Sinks[0].SinkID)
	assert.Equal(t, 1, list.Page.TotalCount)
	_, err = svc.GetSink(ctx, sinkScope{taskScope: source, sink: foreign}, &api.GetSinkPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})

	// So do the settings, the aggregation of the branch and the test of the source.
	_, err = svc.GetSinkSettings(ctx, sinkScope{taskScope: source, sink: foreign}, &api.GetSinkSettingsPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	aggregated, err := svc.AggregationSources(
		ctx, branchWithSinks{sinkScope: d, aggregation: project.AggregationRepository()}, &api.AggregationSourcesPayload{Limit: 100},
	)
	require.NoError(t, err)
	require.Len(t, aggregated.Sources, 1)
	require.Len(t, aggregated.Sources[0].Sinks, 1)
	assert.Equal(t, sinkKey.SinkID, aggregated.Sources[0].Sinks[0].SinkID)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "/test", strings.NewReader(`{"a":1}`))
	require.NoError(t, err)
	tested, err := svc.TestSource(ctx, testedSource{sinkScope: d, request: request}, &api.TestSourcePayload{}, nil)
	require.NoError(t, err)
	require.Len(t, tested.Tables, 1)
	assert.Equal(t, sinkKey.SinkID, tested.Tables[0].SinkID)

	// The statistics of a sink are cleared, and an older version of it restored, only after the sink as it is passes.
	connection.taken()
	err = svc.SinkStatisticsClear(ctx, sinkScope{taskScope: source, sink: foreign}, &api.SinkStatisticsClearPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	assert.Equal(t, []string{"check in.c-foreign.clicks"}, connection.taken())
	moved := newSink("moved", "in.c-own.clicks")
	require.NoError(t, sinks.Update(moved, now(), by, "move", func(s definition.Sink) (definition.Sink, error) {
		s.Table.Keboola.TableID = keboola.MustParseTableID("in.c-foreign.clicks")
		return s, nil
	}).Do(apiContext()).Err())
	connection.taken()
	rollbackOfMoved := sinkScope{taskScope: source, sink: moved}
	assert.Contains(t,
		outcome(svc.RollbackSinkVersion(ctx, rollbackOfMoved, &api.RollbackSinkVersionPayload{VersionNumber: 1})),
		"not allowed to manage this sink",
	)
	assert.Equal(t, []string{"check in.c-foreign.clicks"}, connection.taken())

	// A delete which lost the lock of the sinks writes nothing.
	connection.onCheck = func(operation records.Operation) {
		if operation != records.OperationDelete {
			return
		}
		keys, err := mock.TestEtcdClient().Get(t.Context(), "", etcd.WithPrefix(), etcd.WithKeysOnly())
		assert.NoError(t, err)
		for _, kv := range keys.Kvs {
			if strings.Contains(string(kv.Key), sinksLockName(sourceKey)) {
				_, err = mock.TestEtcdClient().Delete(t.Context(), string(kv.Key))
				assert.NoError(t, err)
			}
		}
	}
	assert.NotEmpty(t, outcome(svc.DeleteSink(ctx, d, &api.DeleteSinkPayload{})))
	stored()
	connection.onCheck = nil

	// A person with a built-in role is never asked about, also for a sink which runs on a record.
	connection.taken()
	builtIn := source
	builtIn.token = guestMasterToken()
	builtInCtx := context.WithValue(context.WithoutCancel(ctx), authorizedCtxKey{}, true)
	builtInCtx = keboolaSinkBridge.ContextWithRecordPerson(builtInCtx, keboolaSinkBridge.RecordPerson{Proof: records.Proof{StorageToken: "1-built-in"}})
	assert.Empty(t, outcome(svc.DisableSink(builtInCtx, sinkScope{taskScope: builtIn, sink: sinkKey}, &api.DisableSinkPayload{})))
	assert.Empty(t, connection.taken())
}
