package bridge_test

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/jonboulle/clockwork"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/distlock"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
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
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"

	deps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
)

// fakeRecords is the Connection of the records of sinks.
type fakeRecords struct {
	lock         sync.Mutex
	proofs       []records.Proof
	created      []records.CreateRequest
	revoked      []int
	failRevoke   bool
	beforeRevoke func(context.Context)
	retired      []string
	retireErr    error
	listed       []records.Record
	// beforeMint runs while a write is between its read and its transaction.
	beforeMint func(recordID int)
	createErr  error
	// limitUntilRevoked refuses every create for the limit of records until this record is revoked.
	limitUntilRevoked int
}

func (f *fakeRecords) Check(context.Context, int, int, []string, records.Operation, records.Proof) error {
	return nil
}

func (f *fakeRecords) ListAll(_ context.Context, afterID, _ int) ([]records.Record, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if afterID > 0 {
		return nil, nil
	}
	return f.listed, nil
}

func (f *fakeRecords) RetireOldToken(_ context.Context, _ int, sourceID, sinkID, oldToken string) error {
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.retireErr != nil {
		return f.retireErr
	}
	f.retired = append(f.retired, sourceID+"/"+sinkID+":"+oldToken)
	return nil
}

func (f *fakeRecords) Create(_ context.Context, request records.CreateRequest, proof records.Proof) (records.Record, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.limitUntilRevoked != 0 && !slices.Contains(f.revoked, f.limitUntilRevoked) {
		return records.Record{}, &records.Error{StatusCode: http.StatusBadRequest, Code: "manage.authorityRecord.limitExceeded"}
	}
	if f.createErr != nil {
		return records.Record{}, f.createErr
	}
	f.created = append(f.created, request)
	f.proofs = append(f.proofs, proof)
	return records.Record{ID: len(f.created), ProjectID: request.ProjectID}, nil
}

func (f *fakeRecords) Revoke(ctx context.Context, recordID int) error {
	if f.beforeRevoke != nil {
		f.beforeRevoke(ctx)
	}
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.failRevoke {
		return errors.New("connection is away")
	}
	f.revoked = append(f.revoked, recordID)
	return nil
}

func (f *fakeRecords) Mint(_ context.Context, _, recordID int) (records.Token, error) {
	if f.beforeMint != nil {
		f.beforeMint(recordID)
	}
	id := fmt.Sprintf("%d", recordID)
	return records.Token{TokenID: id, Token: "minted-" + id, Expires: time.Now().Add(1000000 * time.Hour)}, nil
}

// A sink of a person with custom roles only runs on a record from its creation: the record follows the sink through
// disabling and enabling, and a record which no sink took is revoked. Nobody else's sink gets one.
func TestBridge_SinkRecordLifecycle(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	clk := clockwork.NewFakeClockAt(utctime.MustParse("2000-01-01T01:00:00.000Z").Time())
	by := test.ByUser()
	branchKey := key.BranchKey{ProjectID: 123, BranchID: 456}
	sourceKey := key.SourceKey{BranchKey: branchKey, SourceID: "my-source"}
	sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}

	d, mocked := dependencies.NewMockedAPIScope(t, ctx, deps.WithClock(clk))
	client := mocked.TestEtcdClient()
	defRepo := d.DefinitionRepository()

	connection := &fakeRecords{}
	sinks := d.KeboolaSinkBridge()
	sinks.UseSinkRecords(connection, records.NewProvider(connection, clk, time.Hour), mocked.KeboolaPublicAPI())

	apiCtx := context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI())
	apiCtx = rollback.ContextWith(apiCtx, rollback.New(d.Logger()))

	transport := mocked.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, transport)
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	bridgeTest.MockSuccessJobStorageAPICalls(t, transport)
	bridgeTest.MockFileStorageAPICalls(t, clk, transport)
	tokenCalls := func() int {
		return transport.GetCallCountInfo()["POST https://connection.keboola.local/v2/storage/tokens"]
	}

	session, err := concurrency.NewSession(client)
	require.NoError(t, err)
	defer func() { require.NoError(t, session.Close()) }()
	test.RegisterWriterVolumes(t, ctx, d.StorageRepository().Volume(), session, 1)

	branch := test.NewBranch(branchKey)
	require.NoError(t, defRepo.Branch().Create(&branch, clk.Now(), by).Do(apiCtx).Err())
	source := test.NewSource(sourceKey)
	require.NoError(t, defRepo.Source().Create(&source, clk.Now(), by, "Create source").Do(apiCtx).Err())

	stored := schema.New(d.EtcdSerde())
	record := func() *keboolasink.SinkRecord {
		v, err := stored.SinkRecord().ForSink(sinkKey).GetOrNil(client).Do(ctx).ResultOrErr()
		require.NoError(t, err)
		return v
	}
	toEnd := func(recordID int) bool {
		v, err := stored.SinkRecordEnd().ForRecord(sinkKey, recordID).GetOrNil(client).Do(ctx).ResultOrErr()
		require.NoError(t, err)
		return v != nil
	}
	prepare := func(person keboolaBridge.RecordPerson, change keboolaBridge.SinkChange) (context.Context, func(context.Context)) {
		prepared, finish, err := sinks.PrepareSinkRecords(apiCtx, mocked.KeboolaProjectAPI(), person, []keboolaBridge.SinkChange{change})
		require.NoError(t, err)
		return prepared, finish
	}

	customOnly := keboolaBridge.RecordPerson{CustomOnly: true, Proof: records.Proof{Bearer: "kbc_pat_person"}}
	builtIn := keboolaBridge.RecordPerson{Proof: records.Proof{StorageToken: "1-built-in"}}

	// A sink of a built-in member keeps a stored token, with the move switched on too.
	other := test.NewKeboolaTableSink(key.SinkKey{SourceKey: sourceKey, SinkID: "other"})
	prepared, finish := prepare(builtIn, keboolaBridge.SinkChange{Sink: other, New: true})
	require.NoError(t, defRepo.Sink().Create(&other, clk.Now(), by, "Create sink").Do(prepared).Err())
	finish(ctx)
	assert.Empty(t, connection.created)
	assert.Equal(t, 1, tokenCalls())

	// A person with custom roles only: a record, and no stored token.
	sink := test.NewKeboolaTableSink(sinkKey)
	prepared, finish = prepare(customOnly, keboolaBridge.SinkChange{Sink: sink, New: true})
	require.NoError(t, defRepo.Sink().Create(&sink, clk.Now(), by, "Create sink").Do(prepared).Err())
	finish(ctx)
	require.Len(t, connection.created, 1)
	assert.Equal(t, "in.c-bucket.my-table", connection.created[0].TableID)
	assert.Equal(t, customOnly.Proof, connection.proofs[0])
	assert.Equal(t, 1, record().RecordID)
	assert.Equal(t, 1, tokenCalls())
	assert.Empty(t, connection.revoked)

	// Disabling ends the record, which stays known to be the form of the sink.
	require.NoError(t, defRepo.Sink().Disable(sinkKey, clk.Now(), by, "API").Do(apiCtx).Err())
	assert.True(t, record().Ended)
	assert.Equal(t, []int{1}, connection.revoked)
	assert.False(t, toEnd(1))

	// Without a prepared record an ended sink does not start, and gets no stored token in its place.
	require.Error(t, defRepo.Sink().Enable(sinkKey, clk.Now(), by).Do(apiCtx).Err())
	assert.Equal(t, 1, tokenCalls())

	// A built-in member enabling it keeps it on records, proven by their Storage token.
	clk.Advance(time.Second)
	prepared, finish = prepare(builtIn, keboolaBridge.SinkChange{Sink: sink, Activates: true})
	require.NoError(t, defRepo.Sink().Enable(sinkKey, clk.Now(), by).Do(prepared).Err())
	finish(ctx)
	assert.Equal(t, builtIn.Proof, connection.proofs[1])
	assert.Equal(t, 2, record().RecordID)
	assert.False(t, record().Ended)
	// a new key of the operation, as Connection refuses the one of an ended record
	assert.NotEqual(t, connection.created[0].HolderKey, connection.created[1].HolderKey)
	assert.Equal(t, []int{1}, connection.revoked)
	assert.Equal(t, 1, tokenCalls())

	// At the limit, a record whose revoke failed when its sink stopped is ended before the create is asked again.
	connection.failRevoke = true
	require.NoError(t, defRepo.Sink().Disable(sinkKey, clk.Now(), by, "API").Do(apiCtx).Err())
	assert.True(t, toEnd(2))
	connection.failRevoke, connection.limitUntilRevoked = false, 2
	clk.Advance(time.Second)
	prepared, finish = prepare(builtIn, keboolaBridge.SinkChange{Sink: sink, Activates: true})
	require.NoError(t, defRepo.Sink().Enable(sinkKey, clk.Now(), by).Do(prepared).Err())
	finish(ctx)
	assert.False(t, toEnd(2))
	assert.Equal(t, 3, record().RecordID)
	connection.limitUntilRevoked = 0

	// A record which no write took is revoked.
	_, finish = prepare(customOnly, keboolaBridge.SinkChange{Sink: sink, Activates: true})
	finish(ctx)
	assert.Equal(t, []int{1, 2, 4}, connection.revoked)

	// The record of a failed operation is revoked by its rollback.
	rb := rollback.New(d.Logger())
	failing := rollback.ContextWith(context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI()), rb)
	_, _, err = sinks.PrepareSinkRecords(failing, mocked.KeboolaProjectAPI(), customOnly, []keboolaBridge.SinkChange{{Sink: sink, Activates: true}})
	require.NoError(t, err)
	failure := errors.New("the write failed")
	rb.InvokeIfErr(ctx, &failure)
	assert.Equal(t, []int{1, 2, 4, 5}, connection.revoked)
	assert.Equal(t, 3, record().RecordID)

	// A person with custom roles only who enables a stored-token sink moves it: the old token goes to Connection.
	otherKey := other.SinkKey
	oldToken := func() *keboolasink.OldToken {
		v, err := stored.SinkOldToken().ForToken(otherKey, "1001").GetOrNil(client).Do(ctx).ResultOrErr()
		require.NoError(t, err)
		return v
	}
	asCustomOnly := keboolaBridge.ContextWithRecordPerson(apiCtx, customOnly)
	prepared, finish = prepare(customOnly, keboolaBridge.SinkChange{Sink: other, Activates: true})
	require.NoError(t, defRepo.Sink().Update(otherKey, clk.Now(), by, "change", func(s definition.Sink) (definition.Sink, error) {
		s.Name = "moved"
		return s, nil
	}).Do(prepared).Err())
	finish(ctx)
	token, err := stored.Token().ForSink(otherKey).GetOrNil(client).Do(ctx).ResultOrErr()
	require.NoError(t, err)
	assert.Nil(t, token)
	assert.Equal(t, []string{"my-source/other:my-token"}, connection.retired)
	assert.Nil(t, oldToken())

	// Disabling by such a person retires the token too; one which is not the sink's stays and is not tried again.
	third := test.NewKeboolaTableSink(key.SinkKey{SourceKey: sourceKey, SinkID: "third"})
	require.NoError(t, defRepo.Sink().Create(&third, clk.Now(), by, "Create sink").Do(apiCtx).Err())
	otherKey = third.SinkKey
	connection.retireErr = &records.Error{StatusCode: http.StatusForbidden, Reason: "tokenNotSinkShape"}
	require.NoError(t, defRepo.Sink().Disable(third.SinkKey, clk.Now(), by, "API").Do(asCustomOnly).Err())
	oldTokenOfThird, err := stored.SinkOldToken().ForToken(third.SinkKey, "1002").GetOrNil(client).Do(ctx).ResultOrErr()
	require.NoError(t, err)
	require.NotNil(t, oldTokenOfThird)
	assert.True(t, oldTokenOfThird.Refused)

	// A revoke which fails leaves the entry to be ended.
	connection.failRevoke = true
	clk.Advance(time.Second)
	require.NoError(t, defRepo.Sink().SoftDelete(sinkKey, clk.Now(), by).Do(apiCtx).Err())
	assert.True(t, record().Ended)
	assert.True(t, toEnd(3))
	assert.Equal(t, 0, transport.GetCallCountInfo()[http.MethodDelete+" =~/v2/storage/tokens/[0-9]+$"])

	// The clean-up ends what was left, the failed revoke at once. A record which no sink names is ended only after it
	// was seen like that for the grace time, and one of another origin stays.
	connection.failRevoke, connection.retireErr = false, nil
	connection.revoked = nil
	connection.listed = []records.Record{
		{ID: 3, ProjectID: 123, Origin: "stream-sink"},
		{ID: 50, ProjectID: 123, Origin: "stream-sink"},
		{ID: 52, ProjectID: 123, Origin: "holder-api"},
	}
	everything := func(keboola.ProjectID) (bool, error) { return true, nil }
	require.NoError(t, sinks.CleanSinkRecords(ctx, everything))
	assert.Equal(t, []int{3}, connection.revoked)
	assert.False(t, toEnd(3))

	connection.listed = connection.listed[1:]
	clk.Advance(24*time.Hour - time.Minute)
	require.NoError(t, sinks.CleanSinkRecords(ctx, everything))
	assert.Equal(t, []int{3}, connection.revoked)

	clk.Advance(time.Minute)
	require.NoError(t, sinks.CleanSinkRecords(ctx, everything))
	assert.Equal(t, []int{3, 50}, connection.revoked)
	assert.Equal(t, []string{"my-source/other:my-token"}, connection.retired)
}

// A write which lost the lock of the sinks, or which collided, changes nothing and gives nothing up: the record is
// revoked by the rollback, the old token stays, and the other node writes.
func TestBridge_SinkRecordWriteUnderALostLock(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	clk := clockwork.NewFakeClockAt(utctime.MustParse("2000-01-01T01:00:00.000Z").Time())
	by := test.ByUser()
	branchKey := key.BranchKey{ProjectID: 123, BranchID: 456}
	sourceKey := key.SourceKey{BranchKey: branchKey, SourceID: "my-source"}
	sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}

	d, mocked := dependencies.NewMockedAPIScope(t, ctx, deps.WithClock(clk))
	client := mocked.TestEtcdClient()
	defRepo := d.DefinitionRepository()
	connection := &fakeRecords{}
	sinks := d.KeboolaSinkBridge()
	sinks.UseSinkRecords(connection, records.NewProvider(connection, clk, time.Hour), mocked.KeboolaPublicAPI())

	apiCtx := context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI())
	apiCtx = rollback.ContextWith(apiCtx, rollback.New(d.Logger()))

	transport := mocked.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, transport)
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	bridgeTest.MockSuccessJobStorageAPICalls(t, transport)
	bridgeTest.MockFileStorageAPICalls(t, clk, transport)

	session, err := concurrency.NewSession(client)
	require.NoError(t, err)
	defer func() { require.NoError(t, session.Close()) }()
	test.RegisterWriterVolumes(t, ctx, d.StorageRepository().Volume(), session, 1)

	branch := test.NewBranch(branchKey)
	require.NoError(t, defRepo.Branch().Create(&branch, clk.Now(), by).Do(apiCtx).Err())
	source := test.NewSource(sourceKey)
	require.NoError(t, defRepo.Source().Create(&source, clk.Now(), by, "Create source").Do(apiCtx).Err())
	sink := test.NewKeboolaTableSink(sinkKey)
	require.NoError(t, defRepo.Sink().Create(&sink, clk.Now(), by, "Create sink").Do(apiCtx).Err())

	stored := schema.New(d.EtcdSerde())
	record := func() *keboolasink.SinkRecord {
		v, err := stored.SinkRecord().ForSink(sinkKey).GetOrNil(client).Do(ctx).ResultOrErr()
		require.NoError(t, err)
		return v
	}
	storedToken := func() *keboolasink.Token {
		v, err := stored.Token().ForSink(sinkKey).GetOrNil(client).Do(ctx).ResultOrErr()
		require.NoError(t, err)
		return v
	}
	pending := func() int {
		ends, err := stored.SinkRecordEnd().GetAll(client).Do(ctx).All()
		require.NoError(t, err)
		old, err := stored.SinkOldToken().GetAll(client).Do(ctx).All()
		require.NoError(t, err)
		return len(ends) + len(old)
	}
	rename := func(name string) func(definition.Sink) (definition.Sink, error) {
		return func(s definition.Sink) (definition.Sink, error) {
			s.Name = name
			return s, nil
		}
	}
	name := func() string {
		v, err := defRepo.Sink().Get(sinkKey).Do(ctx).ResultOrErr()
		require.NoError(t, err)
		return v.Name
	}
	customOnly := keboolaBridge.RecordPerson{CustomOnly: true, Proof: records.Proof{Bearer: "kbc_pat_person"}}

	// Two nodes of the API over one etcd, each with its own sessions.
	nodeA := d.DistributedLockProvider()
	nodeB, err := distlock.NewProvider(ctx, distlock.NewConfig(), d)
	require.NoError(t, err)
	lockName := "api.source.sinks." + sourceKey.String()

	// Node A moves the sink; its lock is gone while it mints, and node B writes.
	lockA := nodeA.NewMutex(lockName)
	require.NoError(t, lockA.Lock(ctx))
	connection.beforeMint = func(int) {
		connection.beforeMint = nil
		deleted, err := client.Delete(ctx, lockA.Key())
		require.NoError(t, err)
		require.Equal(t, int64(1), deleted.Deleted)
		lockB := nodeB.NewMutex(lockName)
		require.NoError(t, lockB.Lock(ctx))
		ctxB := rollback.ContextWith(ctx, rollback.New(d.Logger()))
		require.NoError(t, defRepo.Sink().Update(sinkKey, clk.Now(), by, "B", rename("of node B")).RequireLock(lockB).Do(ctxB).Err())
		require.NoError(t, lockB.Unlock(ctx))
	}
	rb := rollback.New(d.Logger())
	ctxA := rollback.ContextWith(context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI()), rb)
	prepared, _, err := sinks.PrepareSinkRecords(ctxA, mocked.KeboolaProjectAPI(), customOnly, []keboolaBridge.SinkChange{{Sink: sink}})
	require.NoError(t, err)
	clk.Advance(time.Second)
	err = defRepo.Sink().Update(sinkKey, clk.Now(), by, "A", rename("of node A")).RequireLock(lockA).Do(prepared).Err()
	var locked op.LockedError
	require.ErrorAs(t, err, &locked)
	rb.InvokeIfErr(ctx, &err)

	assert.Equal(t, "of node B", name())
	assert.Nil(t, record())
	assert.NotNil(t, storedToken())
	assert.Zero(t, pending())
	assert.Equal(t, []int{1}, connection.revoked, "the record node A made")
	assert.Empty(t, connection.retired)

	// A collision alone is retried, and gives the old token up once.
	connection.revoked = nil
	lockA2 := nodeA.NewMutex(lockName + ".second")
	require.NoError(t, lockA2.Lock(ctx))
	connection.beforeMint = func(int) {
		connection.beforeMint = nil
		entity, err := client.Get(ctx, "definition/sink/active/", etcd.WithPrefix())
		require.NoError(t, err)
		require.Len(t, entity.Kvs, 1)
		_, err = client.Put(ctx, string(entity.Kvs[0].Key), string(entity.Kvs[0].Value))
		require.NoError(t, err)
	}
	prepared, _, err = sinks.PrepareSinkRecords(apiCtx, mocked.KeboolaProjectAPI(), customOnly, []keboolaBridge.SinkChange{{Sink: sink}})
	require.NoError(t, err)
	clk.Advance(time.Second)
	require.NoError(t, defRepo.Sink().Update(sinkKey, clk.Now(), by, "A", rename("of node A")).RequireLock(lockA2).Do(prepared).Err())
	assert.Equal(t, 2, record().RecordID)
	assert.Nil(t, storedToken())
	assert.Zero(t, pending())
	assert.Empty(t, connection.revoked)
	assert.Equal(t, []string{"my-source/my-sink:my-token"}, connection.retired)
}

// A record which Connection refuses, or which it does not know of yet, fails the create with nothing written, and the
// bucket and the table made for it are removed.
func TestBridge_SinkRecordRefused(t *testing.T) {
	t.Parallel()

	for status, message := range map[int]string{
		http.StatusForbidden: "not allowed to manage this sink",
		http.StatusNotFound:  "not available on this stack",
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			assertRefusedRecordLeavesNothing(t, status, message)
		})
	}
}

func assertRefusedRecordLeavesNothing(t *testing.T, status int, message string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	d, mocked := dependencies.NewMockedAPIScope(t, ctx)
	connection := &fakeRecords{}
	sinks := d.KeboolaSinkBridge()
	sinks.UseSinkRecords(connection, records.NewProvider(connection, d.Clock(), time.Hour), mocked.KeboolaPublicAPI())
	transport := mocked.MockedHTTPTransport()
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	var deleted []string
	transport.RegisterResponder(http.MethodDelete, `=~/v2/storage/branch/456/(buckets|tables)/`,
		func(request *http.Request) (*http.Response, error) {
			deleted = append(deleted, request.URL.Path)
			return httpmock.NewStringResponse(http.StatusNoContent, ""), nil
		})

	sinkKey := key.SinkKey{
		SourceKey: key.SourceKey{BranchKey: key.BranchKey{ProjectID: 123, BranchID: 456}, SourceID: "my-source"},
		SinkID:    "my-sink",
	}
	sink := test.NewKeboolaTableSink(sinkKey)
	customOnly := keboolaBridge.RecordPerson{CustomOnly: true, Proof: records.Proof{Bearer: "kbc_pat_person"}}
	connection.createErr = &records.Error{StatusCode: status}
	rb := rollback.New(d.Logger())
	_, _, err := sinks.PrepareSinkRecords(
		rollback.ContextWith(ctx, rb), mocked.KeboolaProjectAPI(), customOnly,
		[]keboolaBridge.SinkChange{{Sink: sink, New: true}},
	)
	require.ErrorContains(t, err, message)
	rb.InvokeIfErr(ctx, &err)
	assert.NotEmpty(t, deleted)
	assert.Empty(t, connection.revoked)
	kvs, err := mocked.TestEtcdClient().Get(ctx, "storage/keboola/", etcd.WithPrefix())
	require.NoError(t, err)
	assert.Empty(t, kvs.Kvs)
}
