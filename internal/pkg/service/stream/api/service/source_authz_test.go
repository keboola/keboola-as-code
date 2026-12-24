package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jonboulle/clockwork"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/mapper"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test/dummy"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// sourceScope gives TestSource what it reads of a request.
type sourceScope struct {
	dependencies.SourceRequestScope
	token keboola.Token
	key   key.SourceKey
	req   *http.Request
}

func (s sourceScope) StorageAPIToken() keboola.Token { return s.token }
func (s sourceScope) SourceKey() key.SourceKey       { return s.key }
func (s sourceScope) Request() *http.Request         { return s.req }
func (s sourceScope) Clock() clockwork.Clock         { return clockwork.NewFakeClock() }

// The test of a source shows its sinks, so a person with custom roles may test a source only while it has none.
func TestTestSource_CustomRolesSeeNoSink(t *testing.T) {
	t.Parallel()

	apiScp, mock := dependencies.NewMockedAPIScope(t, t.Context())
	svc := &service{definition: apiScp.DefinitionRepository(), mapper: mapper.New(apiScp, mock.TestConfig())}
	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := apiScp.Clock().Now()

	sinkKey := test.NewSinkKey()
	branch := definition.Branch{BranchKey: sinkKey.BranchKey, IsDefault: true}
	require.NoError(t, apiScp.DefinitionRepository().Branch().Create(&branch, now, by).Do(t.Context()).Err())
	source := test.NewSource(sinkKey.SourceKey)
	require.NoError(t, apiScp.DefinitionRepository().Source().Create(&source, now, by, "create").Do(t.Context()).Err())

	call := func(token keboola.Token) error {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader("{}"))
		d := sourceScope{token: token, key: sinkKey.SourceKey, req: req}
		_, err := svc.TestSource(t.Context(), d, nil, io.NopCloser(strings.NewReader("")))
		return err
	}
	person := customRoleToken()
	require.NoError(t, call(person), "a source without sinks")

	// A sink of the test type opens no file, which would need a disk volume. The result reads its table.
	sink := dummy.NewSink(sinkKey)
	sink.Table = test.NewKeboolaTableSink(sinkKey).Table
	require.NoError(t, apiScp.DefinitionRepository().Sink().Create(&sink, now, by, "create").Do(t.Context()).Err())

	assert.True(t, errors.As(call(person), &svcerrors.ForbiddenError{}))
	require.NoError(t, call(guestMasterToken()), "a master token sees sinks")
}
