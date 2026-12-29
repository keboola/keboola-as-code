package bridge_test

import (
	"context"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

const (
	deleteTokenEndpoint = `=~/v2/storage/tokens/[0-9]+$`
	// sinkTokenSecret is the secret of every token which the mocked Storage API creates.
	sinkTokenSecret = "my-token"
)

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

	lock sync.Mutex
	// deletedWith are the tokens which authorized the requests to delete a token.
	deletedWith []string
	// deletedIDs are the IDs of the tokens named by these requests.
	deletedIDs []string
}

// owner is the node to which the retry is assigned.
type owner struct{}

// notOwner is a node to which the retry is not assigned.
type notOwner struct {
	asked atomic.Int64
}

// noRecordKV refuses every write of a removal record.
type noRecordKV struct{ etcd.KV }

func (owner) IsOwner(string) (bool, error) { return true, nil }

func (v *notOwner) IsOwner(string) (bool, error) {
	v.asked.Add(1)
	return false, nil
}

func (f noRecordKV) Do(ctx context.Context, o etcd.Op) (etcd.OpResponse, error) {
	if o.IsPut() && strings.Contains(string(o.KeyBytes()), "/token-removal/") {
		return etcd.OpResponse{}, errors.New("no write")
	}
	return f.KV.Do(ctx, o)
}

// newRemovalTest creates a Keboola table sink with its token.
func newRemovalTest(t *testing.T, modify ...func(cfg *config.Config)) *removalTest {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	clk := clockwork.NewFakeClockAt(utctime.MustParse("2000-01-01T01:00:00.000Z").Time())
	by := test.ByUser()
	branchKey := key.BranchKey{ProjectID: keboola.ProjectID(123), BranchID: 456}
	sourceKey := key.SourceKey{BranchKey: branchKey, SourceID: "my-source"}
	sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}

	d, mocked := dependencies.NewMockedAPIScopeWithConfig(t, ctx, func(cfg *config.Config) {
		for _, fn := range modify {
			fn(cfg)
		}
	}, deps.WithClock(clk))

	rb := rollback.New(d.Logger())
	apiCtx := rollback.ContextWith(ctx, rb)
	apiCtx = context.WithValue(apiCtx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI())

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
	clk.Advance(time.Hour)

	v := &removalTest{d: d, mocked: mocked, clk: clk, ctx: ctx, apiCtx: apiCtx, rollback: rb, transport: transport, client: client, sinkKey: sinkKey}
	v.answerDelete(http.StatusNoContent, "")
	return v
}

func (v *removalTest) onDelete(responder httpmock.Responder) {
	v.transport.RegisterResponder(http.MethodDelete, deleteTokenEndpoint, func(req *http.Request) (*http.Response, error) {
		v.lock.Lock()
		v.deletedWith = append(v.deletedWith, req.Header.Get("X-StorageAPI-Token"))
		v.deletedIDs = append(v.deletedIDs, path.Base(req.URL.Path))
		v.lock.Unlock()
		return responder(req)
	})
}

func (v *removalTest) answerDelete(status int, code string) {
	if status == http.StatusNoContent {
		v.onDelete(httpmock.NewStringResponder(status, ""))
		return
	}
	v.onDelete(httpmock.NewJsonResponderOrPanic(status, &keboola.StorageError{Message: "no", ErrCode: code}))
}

func (v *removalTest) deletions() []string {
	v.lock.Lock()
	defer v.lock.Unlock()
	return append([]string(nil), v.deletedWith...)
}

func (v *removalTest) requestedIDs() []string {
	v.lock.Lock()
	defer v.lock.Unlock()
	return append([]string(nil), v.deletedIDs...)
}

// failCommits makes the commit of every later sink operation fail, as when the lock of an operation is lost.
func (v *removalTest) failCommits(t *testing.T) {
	t.Helper()

	// The lock is held here, but not in etcd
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
}

// failedUpdate creates the token 1002 in an update which is not committed, and returns the rollback of the update.
func (v *removalTest) failedUpdate(t *testing.T) *rollback.Container {
	t.Helper()

	v.failCommits(t)
	rb := rollback.New(v.d.Logger())
	rename := func(sink definition.Sink) (definition.Sink, error) {
		sink.Name = "Renamed"
		return sink, nil
	}
	ctx := rollback.ContextWith(v.ctx, rb)
	ctx = context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, v.mocked.KeboolaProjectAPI())
	require.Error(t, v.d.DefinitionRepository().Sink().Update(v.sinkKey, v.clk.Now(), test.ByUser(), "Rename", rename).Do(ctx).Err())
	return rb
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

func (v *removalTest) retry(t *testing.T) {
	t.Helper()
	require.NoError(t, v.d.KeboolaSinkBridge().RetryTokenRemovals(v.ctx))
}

func (v *removalTest) active(t *testing.T) (ids []string) {
	t.Helper()
	tokens, err := schema.New(v.d.EtcdSerde()).Token().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	for _, token := range tokens {
		ids = append(ids, token.ID())
	}
	return ids
}

// waiting returns the IDs of the tokens which wait for the removal.
func (v *removalTest) waiting(t *testing.T) (ids []string) {
	t.Helper()
	tokens, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	for _, token := range tokens {
		ids = append(ids, token.ID())
	}
	return ids
}

// keep stores a record of a token which waits for the removal.
func (v *removalTest) keep(t *testing.T, record keboolasink.Token) {
	t.Helper()
	record.SinkKey = v.sinkKey
	require.NoError(t, schema.New(v.d.EtcdSerde()).TokenRemoval().ForToken(v.sinkKey, record.ID()).Put(v.client, record).Do(v.ctx).Err())
}

func TestBridge_TokenIsDeletedWithItsOwnSecret(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.disableSink(t)

	assert.Equal(t, []string{sinkTokenSecret}, v.deletions())
	assert.Empty(t, v.active(t))
	assert.Empty(t, v.waiting(t))
}

func TestBridge_ReplacedTokenIsDeletedWithItsOwnSecret(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.updateSink(t)

	assert.Equal(t, []string{sinkTokenSecret}, v.deletions())
	assert.Equal(t, []string{"1002"}, v.active(t))
	assert.Empty(t, v.waiting(t))
}

func TestBridge_AnswersToTheTokenDeletion(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		status int
		code   string
		gone   bool
	}{
		{name: "not accepted secret", status: http.StatusUnauthorized, code: "storage.tokenInvalid", gone: true},
		{name: "not found", status: http.StatusNotFound, code: "storage.tokens.notFound", gone: true},
		{name: "401 which is not of the Storage API", status: http.StatusUnauthorized},
		{name: "404 which is not of the Storage API", status: http.StatusNotFound},
		{name: "master token", status: http.StatusNotFound, code: "storage.tokens.cannotDeleteMaster"},
		{name: "forbidden", status: http.StatusForbidden, code: "accessDenied"},
		{name: "disabled token", status: http.StatusBadRequest, code: "storage.tokenDisabled"},
		{name: "server error", status: http.StatusInternalServerError, code: "application.error"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			v := newRemovalTest(t)
			v.answerDelete(tc.status, tc.code)
			v.disableSink(t)

			logs := v.mocked.DebugLogger().AllMessages()
			if tc.gone {
				assert.Empty(t, v.waiting(t))
				assert.Contains(t, logs, `"message":"deleted token"`)
			} else {
				assert.Equal(t, []string{"1001"}, v.waiting(t))
				assert.Contains(t, logs, "cannot delete token")
				assert.NotContains(t, logs, `"message":"deleted token"`)
			}
		})
	}
}

func TestBridge_FailedDeletionIsRepeated(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.disableSink(t)
	v.retry(t)
	assert.Equal(t, []string{"1001"}, v.waiting(t))

	v.answerDelete(http.StatusNoContent, "")
	v.retry(t)

	assert.Empty(t, v.waiting(t))
}

func TestBridge_DeletionWithoutAResponseKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.onDelete(httpmock.NewErrorResponder(assert.AnError))
	v.disableSink(t)
	assert.Equal(t, []string{"1001"}, v.waiting(t))
	v.retry(t)
	assert.Equal(t, []string{"1001"}, v.waiting(t))

	v.answerDelete(http.StatusNoContent, "")
	v.retry(t)

	assert.Empty(t, v.waiting(t))
}

func TestBridge_RetryLoopRemovesTheKeptToken(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.disableSink(t)
	v.answerDelete(http.StatusNoContent, "")

	group, err := v.d.DistributionNode().Group(bridge.TokenRemovalGroup)
	require.NoError(t, err)
	v.d.KeboolaSinkBridge().StartTokenRemovalRetry(group)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		v.clk.Advance(keboolasink.NewConfig().TokenRemovalRetryInterval)
		assert.Empty(c, v.waiting(t))
	}, 30*time.Second, 50*time.Millisecond)

	v.d.Process().Shutdown(v.ctx, errors.New("bye bye"))
	v.d.Process().WaitForShutdown()
}

func TestBridge_RetryLoopOfAnotherNodeSendsNothing(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.disableSink(t)
	node := &notOwner{}

	v.d.KeboolaSinkBridge().StartTokenRemovalRetry(node)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		v.clk.Advance(keboolasink.NewConfig().TokenRemovalRetryInterval)
		assert.GreaterOrEqual(c, node.asked.Load(), int64(2))
	}, 30*time.Second, 50*time.Millisecond)
	v.d.Process().Shutdown(v.ctx, errors.New("bye bye"))
	v.d.Process().WaitForShutdown()

	assert.Len(t, v.deletions(), 1, "only the request of the disable")
	assert.Equal(t, []string{"1001"}, v.waiting(t))
}

// The record is written also when the time of the operation is up.
func TestBridge_RollbackWithAnEndedContextKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	ctx, cancel := context.WithCancelCause(v.ctx)
	cancel(errors.New("the time of the operation is up"))

	err := v.d.KeboolaSinkBridge().RollbackToken(ctx, v.sinkKey, keboola.Token{ID: "999", Token: "secret"})

	require.Error(t, err)
	assert.Equal(t, []string{"999"}, v.waiting(t))
	assert.NotContains(t, v.mocked.DebugLogger().AllMessages(), "has to be deleted by hand")
}

func TestBridge_RollbackDeletesTheNewToken(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	rb := v.failedUpdate(t)
	var waitingDuringRequest []string
	v.onDelete(func(*http.Request) (*http.Response, error) {
		waitingDuringRequest = v.waiting(t)
		return httpmock.NewStringResponse(http.StatusNoContent, ""), nil
	})

	rb.Invoke(v.ctx)

	assert.Equal(t, []string{"1002"}, v.requestedIDs())
	assert.Equal(t, []string{sinkTokenSecret}, v.deletions())
	assert.Equal(t, []string{"1002"}, waitingDuringRequest, "the record is stored before the request")
	assert.Equal(t, []string{"1001"}, v.active(t))
	assert.Empty(t, v.waiting(t))
}

func TestBridge_FailedRollbackKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	rb := v.failedUpdate(t)
	v.answerDelete(http.StatusForbidden, "accessDenied")

	rb.Invoke(v.ctx)

	assert.Equal(t, []string{"1002"}, v.waiting(t))
}

// The answer of an applied commit may be lost, then the operation fails and its rollback runs.
func TestBridge_RollbackKeepsATokenInUse(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)

	v.rollback.Invoke(v.ctx)

	assert.Empty(t, v.deletions())
	assert.Equal(t, []string{"1001"}, v.active(t))
	assert.Empty(t, v.waiting(t))
}

func TestBridge_RollbackOfATokenOfAnUnknownUseKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	_, err := v.client.Put(v.ctx, schema.New(v.d.EtcdSerde()).Token().ForSink(v.sinkKey).Key(), "not-a-token")
	require.NoError(t, err)

	v.rollback.Invoke(v.ctx)

	assert.Empty(t, v.deletions())
	assert.Equal(t, []string{"1001"}, v.waiting(t))
}

func TestBridge_RetryNeverRemovesATokenInUse(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: "1001", Token: sinkTokenSecret}})

	v.retry(t)

	assert.Empty(t, v.deletions())
	assert.Equal(t, []string{"1001"}, v.active(t))
	assert.Empty(t, v.waiting(t))
}

func TestBridge_EncryptedSecretIsStoredAndUsed(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t, func(cfg *config.Config) {
		cfg.Encryption.Provider = encryption.ProviderAES
		cfg.Encryption.AES = &encryption.AESConfig{SecretKey: make([]byte, 32)}
	})
	v.answerDelete(http.StatusForbidden, "accessDenied")
	v.disableSink(t)

	records, err := schema.New(v.d.EtcdSerde()).TokenRemoval().GetAll(v.client).Do(v.ctx).All()
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Nil(t, records[0].Token, "the secret is stored encrypted only")

	v.answerDelete(http.StatusNoContent, "")
	v.retry(t)

	assert.Equal(t, []string{sinkTokenSecret}, v.deletions()[1:])
	assert.Empty(t, v.waiting(t))
}

// A request without a secret is answered as one with a wrong secret, so it must not be sent.
func TestBridge_TokenWithoutASecretKeepsTheRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.answerDelete(http.StatusUnauthorized, "storage.tokenInvalid")
	v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: "999"}})

	v.retry(t)

	assert.Empty(t, v.deletions())
	assert.Equal(t, []string{"999"}, v.waiting(t))
	assert.Contains(t, v.mocked.DebugLogger().AllMessages(), "has to be deleted by hand")
}

func TestBridge_RetryPassSkipsARecordWhichCannotBeRead(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: "999", Token: "secret"}})
	// A value which is not a record, an empty one and records without the ID of the token
	sink := `"projectId":123,"branchId":456,"sourceId":"my-source","sinkId":"my-sink"`
	broken := []string{
		"not-a-record",
		"{}",
		"{" + sink + `,"encryptedToken":"abc"}`,
		"{" + sink + `,"token":{"token":"other"}}`,
		// Records of a token without the whole key of its sink
		`{"tokenId":"8","encryptedToken":"abc"}`,
		`{"token":{"id":"8","token":"other"}}`,
		`{"projectId":123,"branchId":456,"sourceId":"my-source","token":{"id":"8","token":"other"}}`,
		`{"branchId":456,"sourceId":"my-source","sinkId":"my-sink","token":{"id":"8","token":"other"}}`,
		`{"projectId":123,"sourceId":"my-source","sinkId":"my-sink","token":{"id":"8","token":"other"}}`,
		`{"projectId":123,"branchId":456,"sinkId":"my-sink","token":{"id":"8","token":"other"}}`,
		// A record of a sink without a token
		"{" + sink + `,"tokenId":"8"}`,
	}
	for i, value := range broken {
		k := schema.New(v.d.EtcdSerde()).TokenRemoval().ForToken(v.sinkKey, strconv.Itoa(i)).Key()
		_, err := v.client.Put(v.ctx, k, value)
		require.NoError(t, err)
	}

	v.retry(t)

	assert.Equal(t, []string{"secret"}, v.deletions())
	logs := v.mocked.DebugLogger().AllMessages()
	assert.Equal(t, len(broken), strings.Count(logs, "cannot read the removal record"))
	assert.NotContains(t, logs, "not-a-record")
}

func TestBridge_FailedCommitDeletesNoToken(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)

	v.failCommits(t)

	require.Error(t, v.d.DefinitionRepository().Sink().Disable(v.sinkKey, v.clk.Now(), test.ByUser(), "test").Do(v.apiCtx).Err())
	rename := func(sink definition.Sink) (definition.Sink, error) {
		sink.Name = "Renamed"
		return sink, nil
	}
	require.Error(t, v.d.DefinitionRepository().Sink().Update(v.sinkKey, v.clk.Now(), test.ByUser(), "Rename", rename).Do(v.apiCtx).Err())

	assert.Empty(t, v.deletions())
	assert.Equal(t, []string{"1001"}, v.active(t))
	assert.Empty(t, v.waiting(t))
}

func TestBridge_TokenOfAnUnknownUseIsNotRemoved(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: "999", Token: "secret"}})
	_, err := v.client.Put(v.ctx, schema.New(v.d.EtcdSerde()).Token().ForSink(v.sinkKey).Key(), "not-a-token")
	require.NoError(t, err)

	v.retry(t)

	assert.Empty(t, v.deletions())
	assert.Equal(t, []string{"999"}, v.waiting(t))
	assert.Equal(t, 1, strings.Count(v.mocked.DebugLogger().AllMessages(), "cannot delete token"))
}

func TestBridge_RollbackSaysWhichTokenStaysWithoutARecord(t *testing.T) {
	t.Parallel()

	const byHand = `token \"999\", it has to be deleted by hand`
	cases := []struct {
		name string
		// inUse saves the token 999 as the one of the sink, unknownUse makes the saved one unreadable.
		inUse, unknownUse, refused bool
		log                        string
	}{
		{name: "deleted"},
		{name: "deletion refused", refused: true, log: byHand},
		{name: "in use", inUse: true},
		{name: "unknown use", unknownUse: true, log: "check it before it is deleted by hand"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			v := newRemovalTest(t)
			activeKey := schema.New(v.d.EtcdSerde()).Token().ForSink(v.sinkKey)
			if tc.inUse {
				active := keboolasink.Token{SinkKey: v.sinkKey, Token: &keboola.Token{ID: "999", Token: "secret"}}
				require.NoError(t, activeKey.Put(v.client, active).Do(v.ctx).Err())
			}
			if tc.unknownUse {
				_, err := v.client.Put(v.ctx, activeKey.Key(), "not-a-token")
				require.NoError(t, err)
			}
			if tc.refused {
				v.answerDelete(http.StatusForbidden, "accessDenied")
			}
			// The client of the bridge, the test reads and writes with another one.
			client := v.d.EtcdClient()
			client.KV = noRecordKV{KV: client.KV}

			err := v.d.KeboolaSinkBridge().RollbackToken(v.ctx, v.sinkKey, keboola.Token{ID: "999", Token: "secret"})

			assert.Equal(t, tc.refused || tc.unknownUse, err != nil)
			logs := v.mocked.DebugLogger().AllMessages()
			if tc.log == "" {
				assert.NotContains(t, logs, "by hand")
			} else {
				assert.Contains(t, logs, tc.log)
				assert.Contains(t, logs, "no write")
			}
			if tc.unknownUse {
				assert.NotContains(t, logs, byHand)
			}
		})
	}
}

func TestBridge_ShutdownEndsThePass(t *testing.T) {
	t.Parallel()

	const interval = 5 * time.Second
	v := newRemovalTest(t, func(cfg *config.Config) { cfg.Sink.Table.Keboola.TokenRemovalRetryInterval = interval })
	for _, id := range []string{"901", "902", "903"} {
		v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: id, Token: "secret"}})
	}
	left, ended := make(chan time.Duration, 3), make(chan struct{}, 3)
	v.onDelete(func(req *http.Request) (*http.Response, error) {
		deadline, _ := req.Context().Deadline()
		left <- time.Until(deadline)
		<-req.Context().Done()
		ended <- struct{}{}
		return nil, req.Context().Err()
	})

	v.d.KeboolaSinkBridge().StartTokenRemovalRetry(owner{})
	v.clk.Advance(interval)
	untilDeadline := <-left
	v.d.Process().Shutdown(v.ctx, errors.New("bye bye"))
	v.d.Process().WaitForShutdown()

	assert.LessOrEqual(t, untilDeadline, interval, "a pass ends before the next one is due")
	require.Len(t, ended, 1)
	assert.Equal(t, []string{"901", "902", "903"}, v.waiting(t))
	logs := v.mocked.DebugLogger().AllMessages()
	assert.Equal(t, 1, strings.Count(logs, "cannot delete token"), "the other records are not tried")
	assert.NotContains(t, logs, "cannot repeat the removal")
}

// Records at the start of the order which get no answer must not use up every pass.
func TestBridge_InterruptedPassGoesOnWithTheNextRecord(t *testing.T) {
	t.Parallel()

	v := newRemovalTest(t)
	for _, id := range []string{"901", "902", "903"} {
		v.keep(t, keboolasink.Token{Token: &keboola.Token{ID: id, Token: "secret"}})
	}
	var endPass context.CancelCauseFunc
	v.onDelete(func(req *http.Request) (*http.Response, error) {
		if path.Base(req.URL.Path) != "901" {
			return httpmock.NewStringResponse(http.StatusNoContent, ""), nil
		}
		endPass(errors.New("no time left"))
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	pass := func() error {
		ctx, cancel := context.WithCancelCause(v.ctx)
		defer cancel(nil)
		endPass = cancel
		return v.d.KeboolaSinkBridge().RetryTokenRemovals(ctx)
	}

	require.Error(t, pass())
	assert.Equal(t, []string{"901"}, v.requestedIDs())

	// The record without an answer is the last one now, so the pass reaches the other two.
	require.NoError(t, pass())
	assert.Equal(t, []string{"901", "902", "903", "901"}, v.requestedIDs())
	assert.Equal(t, []string{"901"}, v.waiting(t))
}
