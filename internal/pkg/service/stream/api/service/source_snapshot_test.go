package service

import (
	"context"
	"fmt"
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
	sinkrepo "github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/repository/sink"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test/dummy"
)

// hookKV runs a hook right after the first read of a key which holds the given part.
type hookKV struct {
	etcd.KV
	part string
	hook func()
	once *sync.Once
}

func (k hookKV) Do(ctx context.Context, op etcd.Op) (etcd.OpResponse, error) {
	response, err := k.KV.Do(ctx, op)
	if op.IsGet() && strings.Contains(string(op.KeyBytes()), k.part) {
		k.once.Do(k.hook)
	}
	return response, err
}

// A sink which is undeleted during the reads of the sinks counts all the same: the address of its source is not
// returned to a person with custom roles only.
func TestGetSource_ASinkUndeletedMeanwhileStillHidesTheAddress(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	sinks := d.project.DefinitionRepository().Sink()
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
	sinkKey := sinkOf(t, d)
	require.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(t.Context()).Err())

	var undeleted bool
	client := d.project.EtcdClient()
	client.KV = hookKV{KV: client.KV, part: "definition/sink/active/", once: &sync.Once{}, hook: func() {
		assert.NoError(t, sinks.Undelete(sinkKey, now, by).Do(context.Background()).Err())
		undeleted = true
	}}

	source, err := svc.GetSource(t.Context(), d, &api.GetSourcePayload{})

	require.NoError(t, err)
	require.True(t, undeleted, "the sink was undeleted during the reads")
	assert.Nil(t, source.HTTP, "no address while the source has a sink")
}

// A sink which is deleted during the reads counts too.
func TestGetSource_ASinkDeletedMeanwhileStillHidesTheAddress(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	sinks := d.project.DefinitionRepository().Sink()
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()
	sinkKey := sinkOf(t, d)

	var deleted bool
	client := d.project.EtcdClient()
	client.KV = hookKV{KV: client.KV, part: "definition/sink/active/", once: &sync.Once{}, hook: func() {
		assert.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(context.Background()).Err())
		deleted = true
	}}

	source, err := svc.GetSource(t.Context(), d, &api.GetSourcePayload{})

	require.NoError(t, err)
	require.True(t, deleted, "the sink was deleted during the reads")
	assert.Nil(t, source.HTTP, "no address while the source has a sink")
}

// The sinks of a branch take more than one page to read, and every page is read at the same revision.
func TestListSources_ASinkUndeletedBetweenPagesStillHidesTheAddress(t *testing.T) {
	t.Parallel()

	svc, d := lockedSource(t, sourceOperation{}, true)
	sources := d.project.DefinitionRepository().Source()
	sinks := d.project.DefinitionRepository().Sink()
	by, now := definition.ByFromToken(keboola.Token{ID: "1"}), d.project.Clock().Now()

	// One source is full, which is one page of sinks, and one more sink is under another source.
	full, other := d, d
	full.key.SourceID, other.key.SourceID = "full", "other"
	for _, sourceKey := range []key.SourceKey{full.key, other.key} {
		source := test.NewSource(sourceKey)
		require.NoError(t, sources.Create(&source, now, by, "create").Do(t.Context()).Err())
	}
	for i := range sinkrepo.MaxSinksPerSource {
		sink := dummy.NewSink(key.SinkKey{SourceKey: full.key, SinkID: key.SinkID(fmt.Sprintf("sink-%03d", i))})
		require.NoError(t, sinks.Create(&sink, now, by, "create").Do(t.Context()).Err())
	}
	sinkOf(t, other)

	sinkKey := sinkOf(t, d)
	require.NoError(t, sinks.SoftDelete(sinkKey, now, by).Do(t.Context()).Err())

	var undeleted bool
	client := d.project.EtcdClient()
	client.KV = hookKV{KV: client.KV, part: "definition/sink/active/", once: &sync.Once{}, hook: func() {
		assert.NoError(t, sinks.Undelete(sinkKey, now, by).Do(context.Background()).Err())
		undeleted = true
	}}

	source := &api.Source{SourceID: d.key.SourceID, HTTP: &api.HTTPSource{}}
	require.NoError(t, svc.hideSinkAddresses(t.Context(), d.token, d.key.BranchKey, source))

	require.True(t, undeleted, "the sink was undeleted during the reads")
	assert.Nil(t, source.HTTP, "no address while the source has a sink")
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
