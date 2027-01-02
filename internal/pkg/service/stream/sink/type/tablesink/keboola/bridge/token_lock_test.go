package bridge_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/model/schema"
	bridgeTest "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"

	deps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
)

// Stopping a sink deletes its stored token in Storage only with a committed write: a write which lost the lock of the
// sinks leaves the sink running on the same token.
func TestBridge_StoredTokenStopUnderALostLock(t *testing.T) {
	t.Parallel()

	for _, operation := range []string{"sink disable", "sink delete", "source disable", "source delete"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			clk := clockwork.NewFakeClockAt(utctime.MustParse("2000-01-01T01:00:00.000Z").Time())
			by := test.ByUser()
			sourceKey := key.SourceKey{BranchKey: key.BranchKey{ProjectID: 123, BranchID: 456}, SourceID: "my-source"}
			sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}

			d, mocked := dependencies.NewMockedAPIScope(t, ctx, deps.WithClock(clk))
			client := mocked.TestEtcdClient()
			defRepo := d.DefinitionRepository()

			apiCtx := context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI())
			apiCtx = rollback.ContextWith(apiCtx, rollback.New(d.Logger()))

			transport := mocked.MockedHTTPTransport()
			bridgeTest.MockTokenStorageAPICalls(t, transport)
			bridgeTest.MockBucketStorageAPICalls(t, transport)
			bridgeTest.MockTableStorageAPICalls(t, transport)
			bridgeTest.MockSuccessJobStorageAPICalls(t, transport)
			bridgeTest.MockFileStorageAPICalls(t, clk, transport)
			deletes := func() int {
				return transport.GetCallCountInfo()[http.MethodDelete+" =~/v2/storage/tokens/[0-9]+$"]
			}

			session, err := concurrency.NewSession(client)
			require.NoError(t, err)
			defer func() { require.NoError(t, session.Close()) }()
			test.RegisterWriterVolumes(t, ctx, d.StorageRepository().Volume(), session, 1)

			branch := test.NewBranch(sourceKey.BranchKey)
			require.NoError(t, defRepo.Branch().Create(&branch, clk.Now(), by).Do(apiCtx).Err())
			source := test.NewSource(sourceKey)
			require.NoError(t, defRepo.Source().Create(&source, clk.Now(), by, "Create source").Do(apiCtx).Err())
			sink := test.NewKeboolaTableSink(sinkKey)
			require.NoError(t, defRepo.Sink().Create(&sink, clk.Now(), by, "Create sink").Do(apiCtx).Err())

			// during runs while the write is being put together, after its reads.
			stop := func(lock op.Mutex, during func()) error {
				hook := func(context.Context) op.Op {
					during()
					return nil
				}
				switch operation {
				case "sink disable":
					return defRepo.Sink().Disable(sinkKey, clk.Now(), by, "API").RequireLock(lock).Write(hook).Do(apiCtx).Err()
				case "sink delete":
					return defRepo.Sink().SoftDelete(sinkKey, clk.Now(), by).RequireLock(lock).Write(hook).Do(apiCtx).Err()
				case "source disable":
					return defRepo.Source().Disable(sourceKey, clk.Now(), by, "API").RequireLock(lock).Write(hook).Do(apiCtx).Err()
				default:
					return defRepo.Source().SoftDelete(sourceKey, clk.Now(), by).RequireLock(lock).Write(hook).Do(apiCtx).Err()
				}
			}
			tokenKept := func() bool {
				token, err := schema.New(d.EtcdSerde()).Token().ForSink(sinkKey).GetOrNil(client).Do(ctx).ResultOrErr()
				require.NoError(t, err)
				return token != nil
			}

			// The lock goes from etcd during the write, and this node still believes it holds it.
			lost := d.DistributedLockProvider().NewMutex("api.source.sinks." + sourceKey.String())
			require.NoError(t, lost.Lock(ctx))
			loseLock := func() {
				_, err := client.Delete(ctx, lost.Key())
				require.NoError(t, err)
			}
			clk.Advance(time.Second)

			var locked op.LockedError
			require.ErrorAs(t, stop(lost, loseLock), &locked)
			assert.Zero(t, deletes())
			assert.True(t, tokenKept())
			kept, err := defRepo.Sink().Get(sinkKey).Do(ctx).ResultOrErr()
			require.NoError(t, err)
			assert.True(t, kept.IsEnabled())

			// With the lock the write is committed, and the token goes.
			lock := d.DistributedLockProvider().NewMutex("api.source.sinks." + sourceKey.String() + ".again")
			require.NoError(t, lock.Lock(ctx))
			require.NoError(t, stop(lock, func() {}))
			assert.Equal(t, 1, deletes())
			assert.False(t, tokenKept())
		})
	}
}
