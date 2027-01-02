package service

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"

	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test/dummy"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// hookKV runs a hook once, right after the first read which match accepts.
type hookKV struct {
	etcd.KV
	match func(etcd.Op) bool
	hook  func()
	once  *sync.Once
}

// failKV fails every operation which match accepts.
type failKV struct {
	etcd.KV
	match func(etcd.Op) bool
}

func (k hookKV) Do(ctx context.Context, op etcd.Op) (etcd.OpResponse, error) {
	response, err := k.KV.Do(ctx, op)
	if k.match(op) {
		k.once.Do(k.hook)
	}
	return response, err
}

func (k failKV) Do(ctx context.Context, op etcd.Op) (etcd.OpResponse, error) {
	if k.match(op) {
		return etcd.OpResponse{}, errors.New("etcd failed")
	}
	return k.KV.Do(ctx, op)
}

// readsLiveSinks matches a read of the live sinks, alone or in a transaction.
func readsLiveSinks(op etcd.Op) bool {
	ops := []etcd.Op{op}
	if op.IsTxn() {
		_, ops, _ = op.Txn()
	}
	return slices.ContainsFunc(ops, func(op etcd.Op) bool {
		return op.IsGet() && strings.Contains(string(op.KeyBytes()), "definition/sink/active/")
	})
}

// A sink which is undeleted or deleted while its source is read counts all the same: the address of the source is not
// returned to a person with custom roles only. The sink changes right after the live sinks were read.
func TestGetSource_ASinkChangedMeanwhileStillHidesTheAddress(t *testing.T) {
	t.Parallel()

	for _, deleted := range []bool{true, false} {
		name := "deleted meanwhile"
		if deleted {
			name = "undeleted meanwhile"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			svc, d := lockedSource(t, sourceOperation{}, true)
			sinks := d.project.DefinitionRepository().Sink()
			by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
			sinkKey := sinkOf(t, d)
			if deleted {
				require.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(t.Context()).Err())
			}

			var changed bool
			client := d.project.EtcdClient()
			client.KV = hookKV{KV: client.KV, match: readsLiveSinks, once: &sync.Once{}, hook: func() {
				if deleted {
					assert.NoError(t, sinks.Undelete(sinkKey, now, by).Do(context.Background()).Err())
				} else {
					assert.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(context.Background()).Err())
				}
				changed = true
			}}

			source, err := svc.GetSource(t.Context(), d, &api.GetSourcePayload{})

			require.NoError(t, err)
			require.True(t, changed, "the sink changed during the reads")
			assert.Nil(t, source.HTTP, "no address while the source has a sink")
		})
	}
}

// The cascade delete lists the sinks: one which is undeleted between the two lists, or deleted after the revision of the
// lists is taken, is in the result.
func TestOwnedSinks_ASinkChangedMeanwhileIsListed(t *testing.T) {
	t.Parallel()

	for _, undelete := range []bool{true, false} {
		name := "deleted meanwhile"
		if undelete {
			name = "undeleted meanwhile"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			svc, d := lockedSource(t, sourceOperation{}, true)
			sinks := d.project.DefinitionRepository().Sink()
			by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
			sinkKey := sinkOf(t, d)
			match := readsLiveSinks
			if undelete {
				require.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(t.Context()).Err())
				// The count which only takes the revision reads no sink: the change comes after the live list.
				match = func(op etcd.Op) bool { return readsLiveSinks(op) && !op.IsCountOnly() }
			}

			var changed bool
			client := d.project.EtcdClient()
			client.KV = hookKV{KV: client.KV, match: match, once: &sync.Once{}, hook: func() {
				if undelete {
					assert.NoError(t, sinks.Undelete(sinkKey, now, by).Do(context.Background()).Err())
				} else {
					assert.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(context.Background()).Err())
				}
				changed = true
			}}

			owned, err := svc.ownedSinks(t.Context(), d.key)

			require.NoError(t, err)
			require.True(t, changed, "the sink changed during the reads")
			require.Len(t, owned, 1)
			assert.Equal(t, sinkKey, owned[0].SinkKey)
		})
	}
}

// The cascade delete cleans up after the deleted sinks too.
func TestLockAndListAllSinks_ListsADeletedSink(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
	sinkKey := sinkOf(t, d)
	require.NoError(t, d.project.DefinitionRepository().Sink().SoftDelete(sinkKey, now, by).Do(t.Context()).Err())

	_, unlock, owned, err := svc.lockAndListAllSinks(t.Context(), d.key)

	require.NoError(t, err)
	defer unlock()
	require.Len(t, owned, 1)
	assert.Equal(t, sinkKey, owned[0].SinkKey)
}

// Sinks which cannot be counted give no address and permit no guarded change.
func TestCustomRoles_AFailedCountRefuses(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	sinkOf(t, d)
	client := d.project.EtcdClient()
	client.KV = failKV{KV: client.KV, match: readsLiveSinks}

	source, err := svc.GetSource(t.Context(), d, &api.GetSourcePayload{})
	require.ErrorContains(t, err, "etcd failed")
	assert.Nil(t, source)
	require.ErrorContains(t, svc.refuseCustomRolesWithSinks(t.Context(), d.token, d.key, "a change"), "etcd failed")
}

// sinkOf creates one sink of the source of the scope.
func sinkOf(t *testing.T, d taskScope) key.SinkKey {
	t.Helper()

	sinkKey := key.SinkKey{SourceKey: d.key, SinkID: test.NewSinkKey().SinkID}
	sink := dummy.NewSink(sinkKey)
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
	require.NoError(t, d.project.DefinitionRepository().Sink().Create(&sink, now, by, "create").Do(t.Context()).Err())
	return sinkKey
}
