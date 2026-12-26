package bridge_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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

	deps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/encryption"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/model/schema"
	bridgeTest "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
)

const (
	tokenRecordsPrefix  = "storage/keboola/secret/token"
	deleteTokenEndpoint = `=~/v2/storage/tokens/[0-9]+$`
)

type fakeRemover struct {
	lock     sync.Mutex
	err      error
	requests []bridge.TokenRemovalRequest
	// during runs while a request is served.
	during func(ctx context.Context)
}

func (f *fakeRemover) RemoveToken(ctx context.Context, request bridge.TokenRemovalRequest) error {
	if f.during != nil {
		f.during(ctx)
	}

	f.lock.Lock()
	defer f.lock.Unlock()
	f.requests = append(f.requests, request)
	return f.err
}

func (f *fakeRemover) answer(err error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.err = err
}

func (f *fakeRemover) calls() []bridge.TokenRemovalRequest {
	f.lock.Lock()
	defer f.lock.Unlock()
	return append([]bridge.TokenRemovalRequest(nil), f.requests...)
}

type removalTest struct {
	d         dependencies.APIScope
	mocked    dependencies.Mocked
	clk       *clockwork.FakeClock
	ctx       context.Context
	apiCtx    context.Context
	rollback  *rollback.Container
	transport *httpmock.MockTransport
	client    *etcd.Client
	sinkKey   key.SinkKey
}

// newRemovalTest creates a Keboola table sink with its token.
func newRemovalTest(t *testing.T, switchOn bool, remover bridge.TokenRemover, modify ...func(cfg *config.Config)) *removalTest {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	clk := clockwork.NewFakeClockAt(utctime.MustParse("2000-01-01T01:00:00.000Z").Time())
	by := test.ByUser()
	branchKey := key.BranchKey{ProjectID: keboola.ProjectID(123), BranchID: 456}
	sourceKey := key.SourceKey{BranchKey: branchKey, SourceID: "my-source"}
	sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}

	d, mocked := dependencies.NewMockedAPIScopeWithConfig(t, ctx, func(cfg *config.Config) {
		cfg.Sink.Table.Keboola.FollowUpByService = switchOn
		for _, fn := range modify {
			fn(cfg)
		}
	}, deps.WithClock(clk))

	rb := rollback.New(d.Logger())
	apiCtx := rollback.ContextWith(ctx, rb)
	apiCtx = context.WithValue(apiCtx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI())
	apiCtx = bridge.ContextWithCauseCredential(apiCtx, "caller-credential")

	transport := mocked.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, transport)
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	bridgeTest.MockFileStorageAPICalls(t, clk, transport)
	// A rollback of the sink creation deletes its staging file, table and bucket too
	transport.RegisterResponder(http.MethodDelete, `=~/v2/storage/branch/456/(tables|buckets)/[^/]+$`, httpmock.NewStringResponder(http.StatusNoContent, ""))
	transport.RegisterResponder(http.MethodDelete, `=~/v2/storage/branch/456/files/[0-9]+$`, httpmock.NewStringResponder(http.StatusNoContent, ""))

	client := mocked.TestEtcdClient()
	session, err := concurrency.NewSession(client)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	test.RegisterWriterVolumes(t, ctx, d.StorageRepository().Volume(), session, 1)
	waitForVolumes(t, d.StorageRepository().Volume(), clk.Now())

	defRepo := d.DefinitionRepository()
	branch := test.NewBranch(branchKey)
	require.NoError(t, defRepo.Branch().Create(&branch, clk.Now(), by).Do(apiCtx).Err())
	source := test.NewSource(sourceKey)
	require.NoError(t, defRepo.Source().Create(&source, clk.Now(), by, "Create source").Do(apiCtx).Err())
	sink := test.NewKeboolaTableSink(sinkKey)
	require.NoError(t, defRepo.Sink().Create(&sink, clk.Now(), by, "Create sink").Do(apiCtx).Err())

	mocked.DebugLogger().Truncate()
	transport.ZeroCallCounters()
	clk.Advance(time.Hour)

	// Set after the clock is moved, so the repeating of failed removals does not run on its own.
	if remover != nil {
		d.KeboolaSinkBridge().UseTokenRemover(remover)
	}

	return &removalTest{d: d, mocked: mocked, clk: clk, ctx: ctx, apiCtx: apiCtx, rollback: rb, transport: transport, client: client, sinkKey: sinkKey}
}

func (v *removalTest) answerDelete(status int, code string) {
	v.transport.RegisterResponder(http.MethodDelete, deleteTokenEndpoint, httpmock.NewJsonResponderOrPanic(status, &keboola.StorageError{Message: "no", ErrCode: code}))
}

func (v *removalTest) deletedByCaller() (count int) {
	for endpoint, n := range v.transport.GetCallCountInfo() {
		if endpoint == http.MethodDelete+" "+deleteTokenEndpoint {
			count += n
		}
	}
	return count
}

func (v *removalTest) disableSink(t *testing.T) {
	t.Helper()
	require.NoError(t, v.d.DefinitionRepository().Sink().Disable(v.sinkKey, v.clk.Now(), test.ByUser(), "test").Do(v.apiCtx).Err())
}

func (v *removalTest) updateSink(t *testing.T) {
	t.Helper()
	update := func(sink definition.Sink) (definition.Sink, error) {
		sink.Name = "Renamed"
		return sink, nil
	}
	require.NoError(t, v.d.DefinitionRepository().Sink().Update(v.sinkKey, v.clk.Now(), test.ByUser(), "Rename", update).Do(v.apiCtx).Err())
}

// records returns the IDs of the tokens in use and of the tokens which wait for the removal.
func (v *removalTest) records(t *testing.T) (active, waiting []string) {
	t.Helper()
	tokenSchema := schema.New(v.d.EtcdSerde())

	inUse, err := tokenSchema.Token().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	for _, token := range inUse {
		active = append(active, token.ID())
	}

	removals, err := tokenSchema.TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	for _, removal := range removals {
		waiting = append(waiting, removal.Record.ID())
	}
	return active, waiting
}

func TestBridge_RefusedTokenDeletionKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, false, nil)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.disableSink(t)

	active, waiting := v.records(t)
	assert.Empty(t, active)
	assert.Equal(t, []string{"1001"}, waiting, "the record of a token which still exists must be kept")

	records, err := v.client.Get(v.ctx, tokenRecordsPrefix, etcd.WithPrefix())
	require.NoError(t, err)
	assert.Len(t, records.Kvs, 1)

	logs := v.mocked.DebugLogger().AllMessages()
	assert.Contains(t, logs, "cannot delete token")
	assert.NotContains(t, logs, `"message":"deleted token"`)
}

func TestBridge_DeletionOfAMissingTokenDropsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, false, nil)
	v.answerDelete(http.StatusNotFound, "storage.tokens.notFound")
	v.disableSink(t)

	active, waiting := v.records(t)
	assert.Empty(t, active)
	assert.Empty(t, waiting)
}

func TestBridge_ServiceRemovesTheToken(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, remover)
	v.disableSink(t)

	require.Len(t, remover.calls(), 1)
	request := remover.calls()[0]
	assert.Equal(t, "my-token", request.Secret)
	assert.Equal(t, keboola.ProjectID(123), request.ProjectID)
	assert.Equal(t, "caller-credential", request.CauseCredential)
	assert.Equal(t, 0, v.deletedByCaller())

	active, waiting := v.records(t)
	assert.Empty(t, active)
	assert.Empty(t, waiting)
}

func TestBridge_ServiceRepeatsAFailedRemoval(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: assert.AnError}
	v := newRemovalTest(t, true, remover)
	v.disableSink(t)

	_, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, waiting)
	assert.Equal(t, 0, v.deletedByCaller(), "a refusal must not fall back to the caller's token")

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
	_, waiting = v.records(t)
	assert.Equal(t, []string{"1001"}, waiting, "a failed repeat keeps the record")
}

func TestBridge_RetryLoopRemovesTheKeptToken(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: assert.AnError}
	v := newRemovalTest(t, true, remover)
	v.disableSink(t)
	remover.answer(nil)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		v.clk.Advance(keboolasink.NewConfig().TokenRemovalRetryInterval)
		_, waiting := v.records(t)
		assert.Empty(c, waiting)
	}, 30*time.Second, 50*time.Millisecond)

	calls := remover.calls()
	require.GreaterOrEqual(t, len(calls), 2)
	assert.Empty(t, calls[len(calls)-1].CauseCredential, "a repeated attempt does not have the credential of the request")
}

func TestBridge_WithoutTheRouteTheCallerTokenIsUsed(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, true, &fakeRemover{err: bridge.ErrTokenRemovalRouteMissing})
	v.disableSink(t)

	assert.Equal(t, 1, v.deletedByCaller())
	_, waiting := v.records(t)
	assert.Empty(t, waiting)
}

func TestBridge_WithoutTheRouteARefusalKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, true, &fakeRemover{err: bridge.ErrTokenRemovalRouteMissing})
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.disableSink(t)

	_, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, waiting)
	assert.NotContains(t, v.mocked.DebugLogger().AllMessages(), `"message":"deleted token"`)
}

func TestBridge_RefusedDeletionOfAReplacedToken(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, false, nil)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.updateSink(t)

	active, waiting := v.records(t)
	assert.Equal(t, []string{"1002"}, active)
	assert.Equal(t, []string{"1001"}, waiting)
}

func TestBridge_ServiceRemovesAReplacedToken(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, remover)
	v.updateSink(t)

	require.Len(t, remover.calls(), 1)
	assert.Equal(t, 0, v.deletedByCaller())
	active, waiting := v.records(t)
	assert.Equal(t, []string{"1002"}, active)
	assert.Empty(t, waiting)
}

func TestBridge_RefusedRollbackKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, false, nil)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.rollback.Invoke(v.ctx)

	_, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, waiting)
}

func TestBridge_RetryNeverRemovesATokenInUse(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, true, nil)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.rollback.Invoke(v.ctx)
	v.transport.ZeroCallCounters()

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))

	active, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, active)
	assert.Empty(t, waiting)
	assert.Equal(t, 0, v.deletedByCaller())
}

func TestBridge_RefusedRemovalIsRepeatedRarely(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: bridge.ErrTokenRemovalRefused}
	v := newRemovalTest(t, true, remover)
	v.disableSink(t)
	require.Len(t, remover.calls(), 1)

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
	require.Len(t, remover.calls(), 1, "not before the interval of a refusal")

	remover.answer(nil)
	v.clk.Advance(keboolasink.NewConfig().TokenRemovalRefusedRetryInterval)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
		_, waiting := v.records(t)
		assert.Empty(c, waiting)
	}, 30*time.Second, 50*time.Millisecond)
	assert.Equal(t, 0, v.deletedByCaller())
}

func TestBridge_NotFoundOfAnExistingTokenKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, false, nil)
	v.answerDelete(http.StatusNotFound, "storage.tokens.cannotDeleteMaster")
	v.disableSink(t)

	_, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, waiting)
}

func TestBridge_ServiceGetsTheDecryptedSecret(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: assert.AnError}
	v := newRemovalTest(t, true, remover, func(cfg *config.Config) {
		cfg.Encryption.Provider = encryption.ProviderAES
		cfg.Encryption.AES = &encryption.AESConfig{SecretKey: make([]byte, 32)}
	})
	v.disableSink(t)

	removals, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	require.Len(t, removals, 1)
	assert.Nil(t, removals[0].Record.Token, "the secret is stored encrypted only")

	remover.answer(nil)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
		_, waiting := v.records(t)
		assert.Empty(c, waiting)
	}, 30*time.Second, 50*time.Millisecond)

	for _, request := range remover.calls() {
		assert.Equal(t, "my-token", request.Secret)
	}
	assert.GreaterOrEqual(t, len(remover.calls()), 2)
}

func TestBridge_TokenWithoutASecretIsNotSentToTheService(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, remover)
	tokenSchema := schema.New(v.d.EtcdSerde())
	removal := keboolasink.TokenRemoval{Record: keboolasink.Token{SinkKey: v.sinkKey, Token: &keboola.Token{ID: "999"}}, RemovedBy: test.ByUser()}
	require.NoError(t, tokenSchema.TokenRemoval().ForToken(v.sinkKey, "999").Put(v.client, removal).Do(v.ctx).Err())

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))

	assert.Empty(t, remover.calls())
	_, waiting := v.records(t)
	assert.Equal(t, []string{"999"}, waiting)
	assert.Contains(t, v.mocked.DebugLogger().AllMessages(), "has to be deleted by hand")
}

// keep stores a record of a token which no sink uses.
func (v *removalTest) keep(t *testing.T, record keboolasink.Token) {
	t.Helper()
	record.SinkKey = v.sinkKey
	removal := keboolasink.TokenRemoval{Record: record, RemovedBy: test.ByUser()}
	require.NoError(t, schema.New(v.d.EtcdSerde()).TokenRemoval().ForToken(v.sinkKey, record.ID()).Put(v.client, removal).Do(v.ctx).Err())
}

func (v *removalTest) keepMany(t *testing.T, count int) {
	t.Helper()
	for i := range count {
		v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: strconv.Itoa(2000 + i), Token: "secret"}})
	}
}

func TestBridge_FailedCommitDeletesNoToken(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, remover)

	// The commit fails as when the lock of an operation is lost: it is held here, but not in etcd
	lock := v.d.DistributedLockProvider().NewMutex("test.lost")
	require.NoError(t, lock.Lock(v.ctx))
	_, err := v.client.Delete(v.ctx, lock.Key())
	require.NoError(t, err)
	lostLock := func(ctx context.Context, _ time.Time, _ definition.By, _, _ *definition.Sink) error {
		op.AtomicOpCtxFrom(ctx).AddFrom(op.Atomic(v.client, &op.NoResult{}).RequireLock(lock).Write(func(context.Context) op.Op {
			return etcdop.NewKey("test/lost").Put(v.client, "value")
		}))
		return nil
	}
	v.d.Plugins().Collection().OnSinkDeactivation(lostLock)
	v.d.Plugins().Collection().OnSinkModification(lostLock)

	require.Error(t, v.d.DefinitionRepository().Sink().Disable(v.sinkKey, v.clk.Now(), test.ByUser(), "test").Do(v.apiCtx).Err())
	rename := func(sink definition.Sink) (definition.Sink, error) {
		sink.Name = "Renamed"
		return sink, nil
	}
	require.Error(t, v.d.DefinitionRepository().Sink().Update(v.sinkKey, v.clk.Now(), test.ByUser(), "Rename", rename).Do(v.apiCtx).Err())

	assert.Empty(t, remover.calls())
	assert.Equal(t, 0, v.deletedByCaller())
	active, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, active)
	assert.Empty(t, waiting)
}

func TestBridge_RollbackStoresTheRecordBeforeTheRequest(t *testing.T) {
	t.Parallel()

	var waitingDuringRequest []string
	remover := &fakeRemover{}
	v := newRemovalTest(t, true, remover)
	remover.during = func(context.Context) {
		_, waitingDuringRequest = v.records(t)
	}
	v.rollback.Invoke(v.ctx)

	assert.Equal(t, []string{"1001"}, waitingDuringRequest)
	_, waiting := v.records(t)
	assert.Empty(t, waiting)
}

func TestBridge_ReplacedTokenKeepsTheRecordWhenTheContextEnds(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, false, nil)
	ctx, cancel := context.WithCancelCause(v.apiCtx)
	defer cancel(nil)
	v.transport.RegisterResponder(http.MethodDelete, deleteTokenEndpoint, func(*http.Request) (*http.Response, error) {
		cancel(nil)
		return httpmock.NewJsonResponse(http.StatusForbidden, &keboola.StorageError{Message: "no", ErrCode: "accessDenied"})
	})

	v.apiCtx = ctx
	v.updateSink(t)

	_, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, waiting)
}

func TestBridge_RefusalIsStoredWhenTheContextEnds(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: bridge.ErrTokenRemovalRefused}
	v := newRemovalTest(t, true, remover)
	ctx, cancel := context.WithCancelCause(v.apiCtx)
	defer cancel(nil)
	remover.during = func(context.Context) { cancel(nil) }

	v.apiCtx = ctx
	v.updateSink(t)

	removals, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	require.Len(t, removals, 1)
	assert.NotNil(t, removals[0].RetryAfter)
}

func TestBridge_RetryPassEndsWhenRemovalsKeepFailing(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: assert.AnError}
	v := newRemovalTest(t, true, nil)
	v.keepMany(t, 10)
	v.d.KeboolaSinkBridge().UseTokenRemover(remover)

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
	assert.Len(t, remover.calls(), keboolasink.NewConfig().TokenRemovalRetryMaxFailures)

	// Another node, or the same one too soon
	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
	assert.Len(t, remover.calls(), keboolasink.NewConfig().TokenRemovalRetryMaxFailures)
}

func TestBridge_RetryPassGoesOnAfterRefusals(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: bridge.ErrTokenRemovalRefused}
	v := newRemovalTest(t, true, nil)
	v.keepMany(t, 10)
	v.d.KeboolaSinkBridge().UseTokenRemover(remover)

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
	assert.Len(t, remover.calls(), 10)
}

func TestBridge_RetryPassSkipsARecordWhichCannotBeRead(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, nil)
	v.keepMany(t, 1)
	broken := schema.New(v.d.EtcdSerde()).TokenRemoval().ForToken(v.sinkKey, "1").Key()
	_, err := v.client.Put(v.ctx, broken, "not-a-record")
	require.NoError(t, err)
	v.d.KeboolaSinkBridge().UseTokenRemover(remover)

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))

	assert.Len(t, remover.calls(), 1)
	logs := v.mocked.DebugLogger().AllMessages()
	assert.Contains(t, logs, "cannot read the removal record")
	assert.NotContains(t, logs, "not-a-record")
}

func TestBridge_RetryPassPostponesASecretWhichCannotBeDecrypted(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, nil)
	v.keep(t, keboolasink.Token{TokenID: "999", EncryptedToken: "junk"})
	v.d.KeboolaSinkBridge().UseTokenRemover(remover)

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))

	assert.Empty(t, remover.calls())
	removals, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	require.Len(t, removals, 1)
	assert.NotNil(t, removals[0].RetryAfter)
}

func TestBridge_FirstRemovalsOfAnOperationShareOneLimit(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{err: assert.AnError}
	v := newRemovalTest(t, true, remover, func(cfg *config.Config) {
		cfg.Sink.Table.Keboola.TokenRemovalFirstAttemptsTimeout = 2 * time.Second
	})
	second := test.NewKeboolaTableSink(key.SinkKey{SourceKey: v.sinkKey.SourceKey, SinkID: "my-sink-2"})
	require.NoError(t, v.d.DefinitionRepository().Sink().Create(&second, v.clk.Now(), test.ByUser(), "Create sink").Do(v.apiCtx).Err())
	// The service does not get an answer until its time is up. The other sink is not even checked then,
	// a check would fail on the value which cannot be read.
	remover.during = func(ctx context.Context) {
		v.breakActiveTokens(t, second.SinkKey)
		<-ctx.Done()
	}

	require.NoError(t, v.d.DefinitionRepository().Source().Disable(v.sinkKey.SourceKey, v.clk.Now(), test.ByUser(), "test").Do(v.apiCtx).Err())

	assert.Len(t, remover.calls(), 1)
	assert.Len(t, v.waiting(t), 2)
	assert.Contains(t, v.mocked.DebugLogger().AllMessages(), "is left to the repeating")
}

// addSink creates one more sink of the source.
func (v *removalTest) addSink(t *testing.T) definition.Sink {
	t.Helper()
	sink := test.NewKeboolaTableSink(key.SinkKey{SourceKey: v.sinkKey.SourceKey, SinkID: "my-sink-2"})
	require.NoError(t, v.d.DefinitionRepository().Sink().Create(&sink, v.clk.Now(), test.ByUser(), "Create sink").Do(v.apiCtx).Err())
	return sink
}

// breakActiveTokens makes the read of the token in use fail for the first sink and the given one.
func (v *removalTest) breakActiveTokens(t *testing.T, other key.SinkKey) {
	t.Helper()
	tokenSchema := schema.New(v.d.EtcdSerde())
	for _, sinkKey := range []key.SinkKey{v.sinkKey, other} {
		_, err := v.client.Put(v.ctx, tokenSchema.Token().ForSink(sinkKey).Key(), "not-a-token")
		require.NoError(t, err)
	}
}

// waiting returns the IDs of the tokens which wait for the removal, also when the tokens in use cannot be read.
func (v *removalTest) waiting(t *testing.T) (ids []string) {
	t.Helper()
	removals, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	for _, removal := range removals {
		ids = append(ids, removal.Record.ID())
	}
	return ids
}

func TestBridge_TokenOfAnUnknownUseIsNotRemoved(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, remover)
	second := v.addSink(t)
	remover.during = func(context.Context) { v.breakActiveTokens(t, second.SinkKey) }

	require.NoError(t, v.d.DefinitionRepository().Source().Disable(v.sinkKey.SourceKey, v.clk.Now(), test.ByUser(), "test").Do(v.apiCtx).Err())

	assert.Len(t, remover.calls(), 1)
	assert.Equal(t, 0, v.deletedByCaller())
	assert.Len(t, v.waiting(t), 1)
	assert.Contains(t, v.mocked.DebugLogger().AllMessages(), "cannot delete token")
}

func TestBridge_WithoutTheRouteTheCallerTokenIsUsedAlsoAfterTheLimit(t *testing.T) {
	t.Parallel()

	const limit = 2 * time.Second
	remover := &fakeRemover{err: bridge.ErrTokenRemovalRouteMissing}
	v := newRemovalTest(t, true, remover, func(cfg *config.Config) {
		cfg.Sink.Table.Keboola.TokenRemovalFirstAttemptsTimeout = limit
	})
	v.addSink(t)
	v.transport.RegisterResponder(http.MethodDelete, deleteTokenEndpoint, func(*http.Request) (*http.Response, error) {
		time.Sleep(limit + 100*time.Millisecond)
		return httpmock.NewStringResponse(http.StatusNoContent, ""), nil
	})
	v.transport.ZeroCallCounters()

	require.NoError(t, v.d.DefinitionRepository().Source().Disable(v.sinkKey.SourceKey, v.clk.Now(), test.ByUser(), "test").Do(v.apiCtx).Err())

	assert.Len(t, remover.calls(), 1, "the service is asked once")
	assert.Equal(t, 2, v.deletedByCaller())
	assert.Empty(t, v.waiting(t))
}

func TestBridge_CheckOfTheTokenInUseEndsWithTheOperation(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, true, &fakeRemover{err: bridge.ErrTokenRemovalRouteMissing})
	v.addSink(t)
	ctx, cancel := context.WithCancelCause(v.apiCtx)
	defer cancel(nil)
	v.transport.RegisterResponder(http.MethodDelete, deleteTokenEndpoint, func(*http.Request) (*http.Response, error) {
		cancel(nil)
		return httpmock.NewStringResponse(http.StatusNoContent, ""), nil
	})

	require.NoError(t, v.d.DefinitionRepository().Source().Disable(v.sinkKey.SourceKey, v.clk.Now(), test.ByUser(), "test").Do(ctx).Err())

	logs := v.mocked.DebugLogger().AllMessages()
	assert.Equal(t, 1, strings.Count(logs, `"message":"deleting token`), "no removal starts for the other sink")
	assert.NotEmpty(t, v.waiting(t))
}

func TestBridge_RefusedRollbackByTheServiceIsRepeatedRarely(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, true, &fakeRemover{err: bridge.ErrTokenRemovalRefused})
	v.rollback.Invoke(v.ctx)

	removals, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	require.Len(t, removals, 1)
	assert.NotNil(t, removals[0].RetryAfter)
}

func TestBridge_RetryPassCountsOnlyFailuresInARow(t *testing.T) {
	t.Parallel()

	remover := &fakeRemover{}
	v := newRemovalTest(t, true, nil)
	v.keepMany(t, 10)
	count := 0
	remover.during = func(context.Context) {
		count++
		if count%keboolasink.NewConfig().TokenRemovalRetryMaxFailures == 0 {
			remover.answer(nil)
		} else {
			remover.answer(assert.AnError)
		}
	}
	v.d.KeboolaSinkBridge().UseTokenRemover(remover)

	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))

	assert.Len(t, remover.calls(), 10)
}

func TestBridge_WithAServiceAccountTokenTheServiceRemoves(t *testing.T) {
	t.Parallel()

	saTokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(saTokenPath, []byte("sa-jwt"), 0o600))

	// No remover is set by the test, the dependencies set it. The mocked Storage API does not serve its requests.
	v := newRemovalTest(t, true, nil, func(cfg *config.Config) {
		cfg.API.KubernetesTokenPath = saTokenPath
		cfg.Sink.Table.Keboola.TokenRemovalTimeout = 2 * time.Second
	})
	v.disableSink(t)

	assert.Equal(t, 0, v.deletedByCaller())
	assert.Contains(t, v.mocked.DebugLogger().AllMessages(), "/manage/internal/auth-bridge/holder-tokens/delete")
	_, waiting := v.records(t)
	assert.Equal(t, []string{"1001"}, waiting)
}
