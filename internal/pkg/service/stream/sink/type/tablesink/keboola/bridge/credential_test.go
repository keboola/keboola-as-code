package bridge

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/jonboulle/clockwork"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/model/schema"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
)

type fixedMinter struct{}

func (fixedMinter) Mint(context.Context, int, int) (records.Token, error) {
	return records.Token{TokenID: "9", Token: "minted-secret", Expires: time.Now().Add(6 * time.Hour)}, nil
}

// A sink with a record has no stored token: it runs on a minted one and creates none.
func TestBridge_SinkWithARecord(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mocked := commonDeps.NewMocked(t, ctx, commonDeps.WithEnabledEtcdClient())
	b := &Bridge{
		logger:    mocked.DebugLogger(),
		client:    mocked.TestEtcdClient(),
		schema:    schema.New(serde.NewJSON(serde.NoValidation)),
		publicAPI: mocked.KeboolaPublicAPI(),
		records: &sinkRecords{
			tokens: records.NewProvider(fixedMinter{}, clockwork.NewRealClock(), time.Hour),
			api:    mocked.KeboolaPublicAPI(),
		},
	}

	sink := definition.Sink{
		SinkKey: key.SinkKey{
			SourceKey: key.SourceKey{BranchKey: key.BranchKey{ProjectID: 123, BranchID: 456}, SourceID: "web"},
			SinkID:    "clicks",
		},
		Type: definition.SinkTypeTable,
		Table: &definition.TableSink{
			Type:    definition.TableTypeKeboola,
			Keboola: &definition.KeboolaTable{TableID: keboola.MustParseTableID("in.c-web.clicks")},
		},
	}
	require.NoError(t, b.schema.SinkRecord().ForSink(sink.SinkKey).Put(b.client, keboolasink.SinkRecord{
		SinkKey: sink.SinkKey, RecordID: 7, BucketID: keboola.MustParseBucketID("in.c-web"),
	}).Do(ctx).Err())

	var used string
	mocked.MockedHTTPTransport().RegisterResponder(http.MethodGet, `=~/v2/storage/jobs/1`,
		func(request *http.Request) (*http.Response, error) {
			used = request.Header.Get("X-Storageapi-Token")
			return httpmock.NewStringResponse(http.StatusOK, `{"id":1,"status":"success"}`), nil
		})
	api, err := b.sinkAPI(ctx, sink.SinkKey)
	require.NoError(t, err)
	_, err = api.GetStorageJobRequest(keboola.StorageJobKey{ID: 1}).Send(ctx)
	require.NoError(t, err)
	assert.Equal(t, "minted-secret", used)

	// Opening a file creates no token, also outside an API request.
	token, err := b.tokenForSink(ctx, time.Now(), sink)
	require.NoError(t, err)
	assert.Equal(t, "minted-secret", token.Token)
	stored, err := b.schema.Token().ForSink(sink.SinkKey).GetOrNil(b.client).Do(ctx).ResultOrErr()
	require.NoError(t, err)
	assert.Nil(t, stored)

	only, err := b.runsOnRecordOnly(ctx, sink.SinkKey)
	require.NoError(t, err)
	assert.True(t, only)

	// The record is narrowed to one bucket.
	sink.Table.Keboola.TableID = keboola.MustParseTableID("in.c-other.clicks")
	_, err = b.tokenForSink(ctx, time.Now(), sink)
	assert.ErrorContains(t, err, "cannot be changed")
}
