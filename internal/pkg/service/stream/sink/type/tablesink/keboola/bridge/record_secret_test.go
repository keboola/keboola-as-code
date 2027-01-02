package bridge_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	etcd "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/plugin"
	keboolaBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	bridgeTest "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
)

const (
	secretMark   = "NEVERLEAVES"
	personBearer = "kbc_pat_" + secretMark
)

// connectionAndStorage is Connection's records of sinks, with everything else answered by the Storage mocks.
type connectionAndStorage struct {
	storage http.RoundTripper

	lock       sync.Mutex
	records    int
	mints      int
	bearerSeen bool
	tokensSeen map[string]bool
	refuseMint bool
	// refuseToken and failStorage answer the next call with a minted token so.
	refuseToken bool
	failStorage bool
}

func (s *connectionAndStorage) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.lock.Lock()
	defer s.lock.Unlock()
	answer := func(status int, body string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
	if strings.Contains(r.Header.Get("X-Subject-Token"), personBearer) {
		s.bearerSeen = true
	}
	token := r.Header.Get("X-StorageApi-Token")
	minted := strings.HasPrefix(token, "minted-")

	switch {
	case strings.HasSuffix(r.URL.Path, "/stream-sinks/records"):
		s.records++
		answer(http.StatusCreated, fmt.Sprintf(`{"id":%d,"projectId":123}`, s.records))
	case strings.HasSuffix(r.URL.Path, "/mint-storage-token"):
		if s.refuseMint {
			answer(http.StatusForbidden, `{"code":"manage.authBridge.mintRefused","error":"refused"}`)
			return
		}
		s.mints++
		answer(http.StatusOK, fmt.Sprintf(
			`{"tokenId":"%d","token":"minted-%s-%d","expires":"%s"}`,
			s.mints, secretMark, s.mints, time.Now().Add(6*time.Hour).Format(time.RFC3339),
		))
	case strings.Contains(r.URL.Path, "/authority-records/"):
		answer(http.StatusOK, `{}`)
	case minted && s.refuseToken:
		s.refuseToken = false
		answer(http.StatusUnauthorized, `{"error":"Invalid access token","code":"storage.tokenInvalid"}`)
	case minted && s.failStorage:
		answer(http.StatusBadRequest, `{"error":"Storage failed","code":"storage.failed"}`)
	default:
		if minted {
			s.tokensSeen[token] = true
		}
		request := r.Clone(r.Context())
		request.URL.Scheme, request.URL.Host, request.Host, request.RequestURI = "https", "connection.keboola.local", "", ""
		response, err := s.storage.RoundTrip(request)
		if err != nil {
			answer(http.StatusInternalServerError, `{"error":"unmocked"}`)
			return
		}
		defer func() { _ = response.Body.Close() }()
		for name, values := range response.Header {
			w.Header()[name] = values
		}
		w.WriteHeader(response.StatusCode)
		_, _ = io.Copy(w, response.Body)
	}
}

// Neither a minted token nor the bearer of the person reaches etcd, a log, a span or an error, whether the calls made
// with them succeed or fail. The records are wired as the bridge wires them.
func TestBridge_SinkRecordSecretsNeverLeave(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	d, mocked := dependencies.NewMockedAPIScope(t, ctx)
	client := mocked.TestEtcdClient()
	defRepo := d.DefinitionRepository()

	transport := mocked.MockedHTTPTransport()
	bridgeTest.MockTokenStorageAPICalls(t, transport)
	bridgeTest.MockBucketStorageAPICalls(t, transport)
	bridgeTest.MockTableStorageAPICalls(t, transport)
	bridgeTest.MockImportAsyncAPICalls(t, transport)
	bridgeTest.MockSuccessJobStorageAPICalls(t, transport)
	bridgeTest.MockFileStorageAPICalls(t, d.Clock(), transport)

	// the index the Storage API client of the records loads
	transport.RegisterResponder(http.MethodGet, "https://connection.keboola.local/v2/storage/",
		httpmock.NewJsonResponderOrPanic(http.StatusOK, map[string]any{"services": []any{}, "features": []any{}}))
	connection := &connectionAndStorage{storage: transport, tokensSeen: map[string]bool{}}
	server := httptest.NewServer(connection)
	t.Cleanup(server.Close)
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("pod-token"), 0o600))
	sinks := d.KeboolaSinkBridge()
	require.NoError(t, sinks.UseSinkRecordsAt(d, server.URL, tokenPath))

	session, err := concurrency.NewSession(client)
	require.NoError(t, err)
	defer func() { require.NoError(t, session.Close()) }()
	test.RegisterWriterVolumes(t, ctx, d.StorageRepository().Volume(), session, 1)

	by := test.ByUser()
	branchKey := key.BranchKey{ProjectID: 123, BranchID: 456}
	sourceKey := key.SourceKey{BranchKey: branchKey, SourceID: "my-source"}
	sinkKey := key.SinkKey{SourceKey: sourceKey, SinkID: "my-sink"}
	person := keboolaBridge.RecordPerson{CustomOnly: true, Proof: records.Proof{Bearer: personBearer}}
	contextWith := func(rb *rollback.Container) context.Context {
		c := context.WithValue(ctx, dependencies.KeboolaProjectAPICtxKey, mocked.KeboolaProjectAPI())
		return keboolaBridge.ContextWithRecordPerson(rollback.ContextWith(c, rb), person)
	}
	apiContext := func() context.Context { return contextWith(rollback.New(d.Logger())) }

	branch := test.NewBranch(branchKey)
	require.NoError(t, defRepo.Branch().Create(&branch, d.Clock().Now(), by).Do(apiContext()).Err())
	source := test.NewSource(sourceKey)
	require.NoError(t, defRepo.Source().Create(&source, d.Clock().Now(), by, "Create source").Do(apiContext()).Err())

	var failures []string
	// write prepares and writes as a task does, and keeps what a task would show.
	write := func(activates, isNew bool, sink definition.Sink, run func(context.Context) error) error {
		rb := rollback.New(d.Logger())
		taskCtx := contextWith(rb)
		prepared, finish, err := sinks.PrepareSinkRecords(
			taskCtx, mocked.KeboolaProjectAPI(), person,
			[]keboolaBridge.SinkChange{{Sink: sink, New: isNew, Activates: activates}},
		)
		if err == nil {
			err = run(prepared)
		}
		if err != nil {
			failures = append(failures, err.Error())
			rb.InvokeIfErr(ctx, &err)
			return err
		}
		finish(ctx)
		return nil
	}
	rename := func(v definition.Sink) (definition.Sink, error) {
		v.Name += "."
		return v, nil
	}
	sink := test.NewKeboolaTableSink(sinkKey)
	update := func() error {
		return write(false, false, sink, func(c context.Context) error {
			return defRepo.Sink().Update(sinkKey, time.Now(), by, "update", rename).Do(c).Err()
		})
	}

	// create, update, disable and enable succeed
	require.NoError(t, write(false, true, sink, func(c context.Context) error {
		return defRepo.Sink().Create(&sink, time.Now(), by, "create").Do(c).Err()
	}))
	require.NoError(t, update())
	require.NoError(t, defRepo.Sink().Disable(sinkKey, time.Now(), by, "API").Do(apiContext()).Err())
	require.NoError(t, write(true, false, sink, func(c context.Context) error {
		return defRepo.Sink().Enable(sinkKey, time.Now(), by).Do(c).Err()
	}))

	// an import, also with the token refused once and with Storage failing
	files, err := d.StorageRepository().File().ListIn(sinkKey).Do(ctx).All()
	require.NoError(t, err)
	require.NotEmpty(t, files)
	file := plugin.File{FileKey: files[len(files)-1].FileKey}
	require.NoError(t, sinks.ImportFile(ctx, file))
	connection.refuseToken = true
	require.NoError(t, sinks.ImportFile(ctx, file))
	connection.failStorage = true
	err = sinks.ImportFile(ctx, file)
	require.Error(t, err)
	failures = append(failures, err.Error())

	// a write whose calls with the minted token fail, and one whose mint is refused
	require.Error(t, update())
	connection.failStorage, connection.refuseMint = false, true
	require.Error(t, write(true, false, sink, func(c context.Context) error {
		return defRepo.Sink().Update(sinkKey, time.Now(), by, "update", rename).Do(c).Err()
	}))
	connection.refuseMint = false
	require.NoError(t, defRepo.Sink().SoftDelete(sinkKey, time.Now(), by).Do(apiContext()).Err())

	// the credentials were used
	assert.True(t, connection.bearerSeen)
	assert.NotEmpty(t, connection.tokensSeen)

	stored, err := client.Get(ctx, "", etcd.WithPrefix())
	require.NoError(t, err)
	var etcdDump strings.Builder
	for _, kv := range stored.Kvs {
		etcdDump.Write(kv.Key)
		etcdDump.Write(kv.Value)
	}
	assert.NotContains(t, etcdDump.String(), secretMark)
	assert.NotContains(t, mocked.DebugLogger().AllMessages(), secretMark)
	assert.NotContains(t, fmt.Sprintf("%+v", mocked.TestTelemetry().Spans(t)), secretMark)
	assert.NotContains(t, strings.Join(failures, "\n"), secretMark)
	assert.Len(t, failures, 3)
}
