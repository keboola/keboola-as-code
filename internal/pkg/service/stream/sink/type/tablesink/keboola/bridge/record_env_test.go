package bridge_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	keboolaBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/model/schema"
	bridgeTest "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"

	deps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
)

var (
	customOnlyPerson = keboolaBridge.RecordPerson{CustomOnly: true, Proof: records.Proof{Bearer: "kbc_pat_person"}}
	builtInPerson    = keboolaBridge.RecordPerson{Proof: records.Proof{StorageToken: "1-built-in"}}
)

// recordEnv is a source with records switched on, over a fake Connection and a mocked Storage.
type recordEnv struct {
	t          *testing.T
	ctx        context.Context
	clk        *clockwork.FakeClock
	d          dependencies.APIScope
	mocked     dependencies.Mocked
	connection *fakeRecords
	transport  *httpmock.MockTransport
	sourceKey  key.SourceKey
}

func newRecordEnv(t *testing.T) *recordEnv {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)

	e := &recordEnv{
		t:          t,
		ctx:        ctx,
		clk:        clockwork.NewFakeClockAt(utctime.MustParse("2000-01-01T01:00:00.000Z").Time()),
		connection: &fakeRecords{},
		sourceKey:  key.SourceKey{BranchKey: key.BranchKey{ProjectID: 123, BranchID: 456}, SourceID: "my-source"},
	}
	e.d, e.mocked = dependencies.NewMockedAPIScope(t, ctx, deps.WithClock(e.clk))
	e.d.KeboolaSinkBridge().UseSinkRecords(
		e.connection, records.NewProvider(e.connection, e.clk, time.Hour), e.mocked.KeboolaPublicAPI(),
	)

	e.transport = e.mocked.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, e.transport)
	bridgeTest.MockBucketStorageAPICalls(t, e.transport)
	bridgeTest.MockTableStorageAPICalls(t, e.transport)
	bridgeTest.MockSuccessJobStorageAPICalls(t, e.transport)
	bridgeTest.MockFileStorageAPICalls(t, e.clk, e.transport)

	session, err := concurrency.NewSession(e.mocked.TestEtcdClient())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })
	test.RegisterWriterVolumes(t, ctx, e.d.StorageRepository().Volume(), session, 1)

	branch := test.NewBranch(e.sourceKey.BranchKey)
	require.NoError(t, e.d.DefinitionRepository().Branch().Create(&branch, e.clk.Now(), test.ByUser()).Do(e.request()).Err())
	source := test.NewSource(e.sourceKey)
	require.NoError(t, e.d.DefinitionRepository().Source().Create(&source, e.clk.Now(), test.ByUser(), "Create source").Do(e.request()).Err())

	return e
}

// request is the context of a request of the API.
func (e *recordEnv) request() context.Context {
	ctx := context.WithValue(e.ctx, dependencies.KeboolaProjectAPICtxKey, e.mocked.KeboolaProjectAPI())
	return rollback.ContextWith(ctx, rollback.New(e.d.Logger()))
}

func (e *recordEnv) bridge() *keboolaBridge.Bridge {
	return e.d.KeboolaSinkBridge()
}

func (e *recordEnv) sinkKey(id key.SinkID) key.SinkKey {
	return key.SinkKey{SourceKey: e.sourceKey, SinkID: id}
}

// prepare prepares the records of one change as the person, and returns the context to write with.
func (e *recordEnv) prepare(
	ctx context.Context, person keboolaBridge.RecordPerson, change keboolaBridge.SinkChange,
) (context.Context, func(context.Context), error) {
	return e.bridge().PrepareSinkRecords(
		ctx, e.mocked.KeboolaProjectAPI(), person, []keboolaBridge.SinkChange{change},
	)
}

// createSink creates a sink as the person does: on a record for custom roles only, on a stored token otherwise.
func (e *recordEnv) createSink(id key.SinkID, person keboolaBridge.RecordPerson) definition.Sink {
	e.t.Helper()
	sink := test.NewKeboolaTableSink(e.sinkKey(id))
	prepared, finish, err := e.prepare(e.request(), person, keboolaBridge.SinkChange{Sink: sink, New: true})
	require.NoError(e.t, err)
	require.NoError(e.t, e.d.DefinitionRepository().Sink().Create(&sink, e.clk.Now(), test.ByUser(), "Create sink").Do(prepared).Err())
	finish(e.ctx)
	return sink
}

func (e *recordEnv) record(id key.SinkID) *keboolasink.SinkRecord {
	e.t.Helper()
	record, err := schema.New(e.d.EtcdSerde()).SinkRecord().ForSink(e.sinkKey(id)).
		GetOrNil(e.mocked.TestEtcdClient()).Do(e.ctx).ResultOrErr()
	require.NoError(e.t, err)
	return record
}

func (e *recordEnv) storedToken(id key.SinkID) *keboolasink.Token {
	e.t.Helper()
	token, err := schema.New(e.d.EtcdSerde()).Token().ForSink(e.sinkKey(id)).
		GetOrNil(e.mocked.TestEtcdClient()).Do(e.ctx).ResultOrErr()
	require.NoError(e.t, err)
	return token
}

// storageCalls is the number of requests Storage got with the method.
func (e *recordEnv) storageCalls(method string) (n int) {
	for call, count := range e.transport.GetCallCountInfo() {
		if len(call) > len(method) && call[:len(method)] == method {
			n += count
		}
	}
	return n
}

func (e *recordEnv) tokenCreates() int {
	return e.transport.GetCallCountInfo()[http.MethodPost+" =~/v2/storage/tokens$"]
}
