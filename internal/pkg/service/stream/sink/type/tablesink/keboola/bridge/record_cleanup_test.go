package bridge_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolaBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/model/schema"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
)

func everyProject(keboola.ProjectID) (bool, error) { return true, nil }

// An etcd which is lost, comes up empty and is restored later costs no record: without its marks the clean-up starts
// to count again, and a record which is named again loses its mark.
func TestBridge_SinkRecordCleanupAfterEtcdLoss(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	client := e.mocked.TestEtcdClient()
	for i := range 3 {
		e.createSink(key.SinkID(fmt.Sprintf("sink-%d", i)), customOnlyPerson)
		e.connection.listed = append(e.connection.listed, records.Record{ID: i + 1, ProjectID: 123, Origin: "stream-sink"})
	}
	marks := func() int {
		all, err := schema.New(e.d.EtcdSerde()).SinkRecordOrphan().GetAll(client).Do(e.ctx).All()
		require.NoError(t, err)
		return len(all)
	}
	run := func() { require.NoError(t, e.bridge().CleanSinkRecords(e.ctx, everyProject)) }

	run()
	assert.Zero(t, marks())

	backup, err := client.Get(e.ctx, "storage/keboola/", etcd.WithPrefix())
	require.NoError(t, err)
	_, err = client.Delete(e.ctx, "storage/keboola/", etcd.WithPrefix())
	require.NoError(t, err)

	run()
	assert.Empty(t, e.connection.revoked)
	assert.Equal(t, 3, marks())

	for _, kv := range backup.Kvs {
		_, err = client.Put(e.ctx, string(kv.Key), string(kv.Value))
		require.NoError(t, err)
	}
	run()
	assert.Zero(t, marks())
	e.clk.Advance(48 * time.Hour)
	run()
	assert.Empty(t, e.connection.revoked)

	// A mark of a record which Connection lists no more goes with it.
	e.connection.listed = []records.Record{{ID: 90, ProjectID: 123, Origin: "stream-sink"}}
	run()
	assert.Equal(t, 1, marks())
	e.connection.listed = nil
	run()
	assert.Zero(t, marks())
	assert.Empty(t, e.connection.revoked)
}

// At the limit of records, one which no sink names goes only after the grace time too: until then the create is
// refused for the limit.
func TestBridge_SinkRecordLimitKeepsYoungRecords(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	e.connection.listed = []records.Record{{ID: 90, ProjectID: 123, Origin: "stream-sink"}}
	e.connection.limitUntilRevoked = 90
	create := func() error {
		sink := test.NewKeboolaTableSink(e.sinkKey("my-sink"))
		_, _, err := e.prepare(e.request(), customOnlyPerson, keboolaBridge.SinkChange{Sink: sink, New: true})
		return err
	}

	require.ErrorContains(t, create(), "as many sinks on authority records as it may have")
	assert.Empty(t, e.connection.revoked)

	e.clk.Advance(24 * time.Hour)
	require.NoError(t, create())
	assert.Equal(t, 90, e.connection.revoked[0])
}
