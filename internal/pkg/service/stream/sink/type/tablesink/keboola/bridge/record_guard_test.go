package bridge_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	keboolaBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// An operation which failed may have been written all the same, so its rollback asks the sink before it revokes the
// record.
func TestBridge_SinkRecordRollbackAfterACommittedWrite(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	// the rollback of the operation removes the bucket and the table made for the record too
	e.transport.RegisterResponder(http.MethodDelete, `=~/v2/storage/branch/456/(buckets|tables)/`,
		httpmock.NewStringResponder(http.StatusNoContent, ""))
	rb := rollback.New(e.d.Logger())
	ctx := rollback.ContextWith(
		context.WithValue(e.ctx, dependencies.KeboolaProjectAPICtxKey, e.mocked.KeboolaProjectAPI()), rb,
	)
	sink := test.NewKeboolaTableSink(e.sinkKey("my-sink"))
	prepared, _, err := e.prepare(ctx, customOnlyPerson, keboolaBridge.SinkChange{Sink: sink, New: true})
	require.NoError(t, err)
	require.NoError(t, e.d.DefinitionRepository().Sink().Create(&sink, e.clk.Now(), test.ByUser(), "c").Do(prepared).Err())

	failure := errors.New("the answer of the write was lost")
	rb.InvokeIfErr(e.ctx, &failure)
	assert.Empty(t, e.connection.revoked)
	assert.Equal(t, 1, e.record("my-sink").RecordID)
}

// A stopped sink asks for no token: its record is revoked, and only enabling it makes a new one.
func TestBridge_StoppedSinkMintsNoToken(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	e.createSink("my-sink", customOnlyPerson)
	sinkKey := e.sinkKey("my-sink")
	e.clk.Advance(time.Second)
	require.NoError(t, e.d.DefinitionRepository().Sink().Disable(sinkKey, e.clk.Now(), test.ByUser(), "API").Do(e.request()).Err())

	var mints int
	e.connection.beforeMint = func(int) { mints++ }
	e.clk.Advance(time.Second)
	err := e.d.DefinitionRepository().Sink().Enable(sinkKey, e.clk.Now(), test.ByUser()).Do(e.request()).Err()
	require.ErrorContains(t, err, "is stopped, enable it again")
	assert.Zero(t, mints)
}

// A stored token is created with the token of the request, which a person with custom roles only may not do.
func TestBridge_NoStoredTokenForCustomRolesOnly(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	ctx := keboolaBridge.ContextWithRecordPerson(e.request(), customOnlyPerson)
	sink := test.NewKeboolaTableSink(e.sinkKey("my-sink"))
	err := e.d.DefinitionRepository().Sink().Create(&sink, e.clk.Now(), test.ByUser(), "c").Do(ctx).Err()
	require.ErrorContains(t, err, "custom roles cannot give a sink a stored token")
	assert.Zero(t, e.tokenCreates())
}

// A record is narrowed to one bucket, so a sink which is pointed elsewhere gets a new one.
func TestBridge_SinkRecordFollowsTheBucket(t *testing.T) {
	t.Parallel()

	e := newRecordEnv(t)
	sink := e.createSink("my-sink", customOnlyPerson)
	retarget := func(s definition.Sink) (definition.Sink, error) {
		s.Table.Keboola.TableID = keboola.MustParseTableID("in.c-other.my-table")
		return s, nil
	}
	changed, err := retarget(sink)
	require.NoError(t, err)

	prepared, finish, err := e.prepare(e.request(), builtInPerson, keboolaBridge.SinkChange{Sink: changed})
	require.NoError(t, err)
	e.clk.Advance(time.Second)
	require.NoError(t, e.d.DefinitionRepository().Sink().Update(sink.SinkKey, e.clk.Now(), test.ByUser(), "d", retarget).Do(prepared).Err())
	finish(context.WithoutCancel(e.ctx))

	require.Len(t, e.connection.created, 2)
	assert.Equal(t, "in.c-other.my-table", e.connection.created[1].TableID)
	assert.Equal(t, 2, e.record("my-sink").RecordID)
	assert.Equal(t, keboola.MustParseBucketID("in.c-other"), e.record("my-sink").BucketID)
	assert.Equal(t, []int{1}, e.connection.revoked)
}
