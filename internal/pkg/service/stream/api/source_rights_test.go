package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/keboola/keboola-as-code/internal/pkg/filesystem"
	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	bridgeTest "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/level/local/volume/assignment"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
)

type deleteTest struct {
	ctx       context.Context
	apiScp    streamDeps.APIScope
	mock      streamDeps.Mocked
	transport *httpmock.MockTransport
	sourceKey key.SourceKey
	sinkKey   key.SinkKey
	url       string
}

// newDeleteTest serves the API for a token which cannot delete buckets, with one source and its sink.
func newDeleteTest(t *testing.T, followUpByService bool) *deleteTest {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)

	saTokenPath := filesystem.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(saTokenPath, []byte("sa-jwt"), 0o600))

	resolverTransport := httpmock.NewMockTransport()
	resolverTransport.RegisterResponder(http.MethodPost, "https://connection.keboola.local"+authBridgeResolvePath, func(_ *http.Request) (*http.Response, error) {
		resp := httpmock.NewStringResponse(http.StatusOK, `{"storageToken":"legacy-token","projectId":123,"tokenDetail":{"id":"token-id","isMasterToken":true,"canManageBuckets":false,"admin":{"id":1,"name":"Jane","role":"share"},"owner":{"id":123,"name":"Project 123"}}}`)
		resp.Header.Set("Content-Type", "application/json")
		return resp, nil
	})

	apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, ctx, func(cfg *config.Config) {
		cfg.API.KubernetesTokenPath = saTokenPath
		cfg.Sink.Table.Keboola.FollowUpByService = followUpByService
	}, commonDeps.WithMockedExchangerHTTPClient(&http.Client{Transport: resolverTransport}))

	transport := mock.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, transport)
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	bridgeTest.MockFileStorageAPICalls(t, mock.Clock(), transport)
	// The project scope of the exchanged token reads the stack index
	transport.RegisterResponder(http.MethodGet, `=~/v2/storage/\?exclude=components$`, httpmock.NewStringResponder(http.StatusOK, `{"services":[],"features":[]}`).HeaderSet(http.Header{"Content-Type": []string{"application/json"}}))

	// Answered, so that a deletion which should not happen is counted below
	transport.RegisterResponder(http.MethodDelete, `=~/v2/storage/branch/456/(tables|buckets|files)/[^/]+$`, httpmock.NewStringResponder(http.StatusNoContent, ""))

	client := mock.TestEtcdClient()
	session, err := concurrency.NewSession(client)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	test.RegisterWriterVolumes(t, ctx, apiScp.StorageRepository().Volume(), session, 1)
	// The repository mirrors the volumes, a file can be opened only once it sees them
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NotEmpty(c, apiScp.StorageRepository().Volume().AssignVolumes(assignment.NewConfig(), mock.Clock().Now()).Volumes)
	}, 10*time.Second, 10*time.Millisecond)

	branchKey := key.BranchKey{ProjectID: keboola.ProjectID(123), BranchID: 456}
	sourceKey := key.SourceKey{BranchKey: branchKey, SourceID: "my-source"}
	sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}
	apiCtx := rollback.ContextWith(ctx, rollback.New(apiScp.Logger()))
	apiCtx = context.WithValue(apiCtx, streamDeps.KeboolaProjectAPICtxKey, mock.KeboolaProjectAPI())
	repo := apiScp.DefinitionRepository()
	branch := test.NewBranch(branchKey)
	require.NoError(t, repo.Branch().Create(&branch, mock.Clock().Now(), test.ByUser()).Do(apiCtx).Err())
	source := test.NewSource(sourceKey)
	require.NoError(t, repo.Source().Create(&source, mock.Clock().Now(), test.ByUser(), "Create source").Do(apiCtx).Err())
	sink := test.NewKeboolaTableSink(sinkKey)
	require.NoError(t, repo.Sink().Create(&sink, mock.Clock().Now(), test.ByUser(), "Create sink").Do(apiCtx).Err())
	transport.ZeroCallCounters()
	mock.DebugLogger().Truncate()

	server := NewServer(ctx, apiScp, mock.TestConfig())
	ts := httptest.NewServer(server.Handler)
	t.Cleanup(ts.Close)

	return &deleteTest{ctx: ctx, apiScp: apiScp, mock: mock, transport: transport, sourceKey: sourceKey, sinkKey: sinkKey, url: ts.URL}
}

// delete calls the API, the work is done by a task afterwards.
func (v *deleteTest) delete(t *testing.T, path string) {
	t.Helper()
	req, err := http.NewRequestWithContext(v.ctx, http.MethodDelete, v.url+path, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer kbc_pat_secret")
	req.Header.Set(middleware.ProjectIDHeader, "123")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(body))
}

// A token which cannot delete buckets must not delete the source, its sinks or their tokens either.
func TestStreamEndpoint_CascadeWithoutTheRightChangesNothing(t *testing.T) {
	t.Parallel()

	v := newDeleteTest(t, true)
	v.delete(t, "/v1/branches/456/sources/my-source?cascade=true")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Contains(c, v.mock.DebugLogger().AllMessages(), "nothing has been deleted")
	}, 20*time.Second, 50*time.Millisecond)

	require.NoError(t, v.apiScp.DefinitionRepository().Source().Get(v.sourceKey).Do(v.ctx).Err())
	require.NoError(t, v.apiScp.DefinitionRepository().Sink().Get(v.sinkKey).Do(v.ctx).Err())
	for endpoint, count := range v.transport.GetCallCountInfo() {
		if strings.HasPrefix(endpoint, http.MethodDelete+" ") {
			assert.Zero(t, count, endpoint)
		}
	}
}

// With the switch off the rights are left to Storage API, as for any other request.
func TestStreamEndpoint_CascadeIsNotCheckedWithTheSwitchOff(t *testing.T) {
	t.Parallel()

	v := newDeleteTest(t, false)
	v.delete(t, "/v1/branches/456/sources/my-source?cascade=true")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Error(c, v.apiScp.DefinitionRepository().Source().Get(v.sourceKey).Do(v.ctx).Err())
	}, 20*time.Second, 50*time.Millisecond)
	assert.NotContains(t, v.mock.DebugLogger().AllMessages(), "nothing has been deleted")
}

type causeRecorder struct {
	causes chan string
}

func (r *causeRecorder) RemoveToken(_ context.Context, request bridge.TokenRemovalRequest) error {
	r.causes <- request.CauseCredential
	return nil
}

func TestStreamEndpoint_RemovalNamesTheCredentialOfTheRequest(t *testing.T) {
	t.Parallel()

	v := newDeleteTest(t, true)
	recorder := &causeRecorder{causes: make(chan string, 1)}
	v.apiScp.KeboolaSinkBridge().UseTokenRemover(recorder)
	v.delete(t, "/v1/branches/456/sources/my-source/sinks/my-sink")

	select {
	case cause := <-recorder.causes:
		assert.Equal(t, "Bearer kbc_pat_secret", cause)
	case <-time.After(20 * time.Second):
		t.Fatal("the token was not removed")
	}
}
