package bridge_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolaBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/model/schema"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
)

// The sinks of a source stay locked while their records are revoked, so a Connection which fails is asked once, within
// the deadline of the task, and the clean-up ends the rest.
func TestBridge_SinkRecordRevokesWithFailingConnection(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	for i := range 3 {
		e.createSink(key.SinkID(fmt.Sprintf("sink-%d", i)), customOnlyPerson)
	}
	var attempts int
	var deadline time.Time
	e.connection.beforeRevoke = func(ctx context.Context) {
		attempts++
		deadline, _ = ctx.Deadline()
	}
	e.connection.failRevoke = true

	// The task has less time than the timeout of one call to Connection.
	task, cancel := context.WithTimeout(e.request(), 10*time.Second)
	defer cancel()
	e.clk.Advance(time.Second)
	require.NoError(t, e.d.DefinitionRepository().Source().Disable(e.sourceKey, e.clk.Now(), test.ByUser(), "API").Do(task).Err())
	taskDeadline, _ := task.Deadline()
	assert.Equal(t, 1, attempts)
	assert.False(t, deadline.After(taskDeadline))

	waiting := func() int {
		all, err := schema.New(e.d.EtcdSerde()).SinkRecordEnd().GetAll(e.mocked.TestEtcdClient()).Do(e.ctx).All()
		require.NoError(t, err)
		return len(all)
	}
	assert.Equal(t, 3, waiting())

	e.connection.failRevoke = false
	require.NoError(t, e.bridge().CleanSinkRecords(e.ctx, everyProject))
	assert.Zero(t, waiting())
	assert.ElementsMatch(t, []int{1, 2, 3}, e.connection.revoked)
}

// At the limit of records the create runs under the lock of the sinks, so a Connection which fails to revoke is asked
// once there; the periodic clean-up tries every entry.
func TestBridge_SinkRecordLimitWithFailingRevoke(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	for i := range 3 {
		e.createSink(key.SinkID(fmt.Sprintf("sink-%d", i)), customOnlyPerson)
	}
	var attempts int
	e.connection.beforeRevoke = func(context.Context) { attempts++ }
	e.connection.failRevoke = true
	e.clk.Advance(time.Second)
	require.NoError(t, e.d.DefinitionRepository().Source().Disable(e.sourceKey, e.clk.Now(), test.ByUser(), "API").Do(e.request()).Err())

	attempts = 0
	e.connection.limitUntilRevoked = 99
	sink := test.NewKeboolaTableSink(e.sinkKey("one-more"))
	_, _, err := e.prepare(e.request(), customOnlyPerson, keboolaBridge.SinkChange{Sink: sink, New: true})
	require.ErrorContains(t, err, "as many sinks on authority records as it may have")
	assert.Equal(t, 1, attempts)

	attempts = 0
	require.NoError(t, e.bridge().CleanSinkRecords(e.ctx, everyProject))
	assert.Equal(t, 3, attempts)
}
