package service

import (
	"context"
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
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/mapper"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/test/dummy"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// errTaskStart is what a request past the guards ends with: its scope cannot start a task.
var errTaskStart = errors.New("a task would start")

// startStub is a sourceScope which stops an operation where it starts its task.
type startStub struct{ sourceScope }

func (startStub) ProjectID() keboola.ProjectID { panic(errTaskStart) }

// callUntilTask runs an operation and returns its error, errTaskStart when it got as far as its task.
func callUntilTask(call func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if r != errTaskStart { //nolint:errorlint // the very value the stub panics with
				panic(r)
			}
			err = errTaskStart
		}
	}()
	return call()
}

// sourceScope gives TestSource what it reads of a request.
type sourceScope struct {
	dependencies.SourceRequestScope
	token keboola.Token
	key   key.SourceKey
	req   *http.Request
}

func (s sourceScope) StorageAPIToken() keboola.Token { return s.token }
func (s sourceScope) SourceKey() key.SourceKey       { return s.key }
func (s sourceScope) BranchKey() key.BranchKey       { return s.key.BranchKey }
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

	// A deleted sink is not in the result of the test, so it does not refuse one.
	require.NoError(t, apiScp.DefinitionRepository().Sink().SoftDelete(sinkKey, now, by).Do(t.Context()).Err())
	require.NoError(t, call(person), "a source whose only sink is deleted")
}

// The settings of a source are the defaults of its sinks and its secret is the address they are fed by, so a person
// with custom roles may change, roll back or rotate them only while the source has no sink.
func TestSourceSettings_CustomRolesReachNoSink(t *testing.T) {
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

	// The right of stream:source:manage is granted before the operation.
	ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
	person := sourceScope{token: customRoleToken(), key: sinkKey.SourceKey}
	require.NoError(t, svc.refuseCustomRolesWithSinks(ctx, person.token, person.key, "change"), "a source without sinks")

	sink := dummy.NewSink(sinkKey)
	require.NoError(t, apiScp.DefinitionRepository().Sink().Create(&sink, now, by, "create").Do(t.Context()).Err())

	_, err := svc.UpdateSourceSettings(ctx, person, &api.UpdateSourceSettingsPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	require.ErrorContains(t, err, "a change of the settings of a source with sinks")

	_, err = svc.RollbackSourceVersion(ctx, person, &api.RollbackSourceVersionPayload{VersionNumber: 1})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	require.ErrorContains(t, err, "a rollback of a source with sinks")

	_, err = svc.RotateSourceSecret(ctx, person, &api.RotateSourceSecretPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	require.ErrorContains(t, err, "a rotation of the secret of a source with sinks")

	master := sourceScope{token: guestMasterToken(), key: sinkKey.SourceKey}
	require.NoError(t, svc.refuseCustomRolesWithSinks(ctx, master.token, master.key, "change"), "a master token is not limited")
}

// A deleted sink comes back by an undelete, fed by the address its source has then: it counts as a sink of the source.
func TestCustomRoles_ADeletedSinkCounts(t *testing.T) {
	t.Parallel()

	svc, fedKey, apiScp := sourceWithSink(t)
	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := apiScp.Clock().Now()
	sinks, err := svc.definition.Sink().List(fedKey).Do(t.Context()).All()
	require.NoError(t, err)
	require.Len(t, sinks, 1)
	require.NoError(t, apiScp.DefinitionRepository().Sink().SoftDelete(sinks[0].SinkKey, now, by).Do(t.Context()).Err())

	ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
	person := sourceScope{token: customRoleToken(), key: fedKey}

	one, err := svc.GetSource(ctx, person, &api.GetSourcePayload{})
	require.NoError(t, err)
	assert.Nil(t, one.HTTP, "no address while the only sink is deleted")

	_, err = svc.RotateSourceSecret(ctx, person, &api.RotateSourceSecretPayload{})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
}

// A new source takes over the versions of a deleted one with the same ID, its old secrets among them, so a person with
// custom roles may not create a source over a deleted one which had a sink.
func TestCreateSource_CustomRolesReplaceNoSourceWithSinks(t *testing.T) {
	t.Parallel()

	svc, fedKey, apiScp := sourceWithSink(t)
	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := apiScp.Clock().Now()
	require.NoError(t, apiScp.DefinitionRepository().Source().SoftDelete(fedKey, now, by).Do(t.Context()).Err())

	ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
	person := startStub{sourceScope{token: customRoleToken(), key: fedKey}}
	create := func(id key.SourceID) error {
		return callUntilTask(func() error {
			_, err := svc.CreateSource(ctx, person, &api.CreateSourcePayload{
				SourceID: &id, Name: "again", Type: definition.SourceTypeHTTP,
			})
			return err
		})
	}

	err := create(fedKey.SourceID)
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	require.ErrorContains(t, err, "a replacement of a source with sinks")
	require.ErrorIs(t, create("a-new-one"), errTaskStart)
}

// Another type gets a new secret, so a person with custom roles may not switch the type of a source which has a sink.
func TestUpdateSource_CustomRolesKeepTheTypeOfASourceWithSinks(t *testing.T) {
	t.Parallel()

	svc, key, _ := sourceWithSink(t)
	ctx := context.WithValue(t.Context(), authorizedCtxKey{}, true)
	person := startStub{sourceScope{token: customRoleToken(), key: key}}
	update := func(payload *api.UpdateSourcePayload) error {
		return callUntilTask(func() error {
			_, err := svc.UpdateSource(ctx, person, payload)
			return err
		})
	}

	otlp, http := definition.SourceTypeOTLP, definition.SourceTypeHTTP
	err := update(&api.UpdateSourcePayload{Type: &otlp})
	require.ErrorAs(t, err, &svcerrors.ForbiddenError{})
	require.ErrorContains(t, err, "a change of the type of a source with sinks")

	name := "renamed"
	require.ErrorIs(t, update(&api.UpdateSourcePayload{Type: &http, Name: &name}), errTaskStart, "the same type")
	require.ErrorIs(t, update(&api.UpdateSourcePayload{Name: &name}), errTaskStart, "no type")
}

// sourceWithSink is a service over a repository which holds one HTTP source with one sink.
func sourceWithSink(t *testing.T) (*service, key.SourceKey, dependencies.APIScope) {
	t.Helper()

	apiScp, mock := dependencies.NewMockedAPIScope(t, t.Context())
	svc := &service{definition: apiScp.DefinitionRepository(), mapper: mapper.New(apiScp, mock.TestConfig())}
	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := apiScp.Clock().Now()

	sinkKey := test.NewSinkKey()
	branch := definition.Branch{BranchKey: sinkKey.BranchKey, IsDefault: true}
	require.NoError(t, apiScp.DefinitionRepository().Branch().Create(&branch, now, by).Do(t.Context()).Err())
	source := test.NewHTTPSource(sinkKey.SourceKey)
	require.NoError(t, apiScp.DefinitionRepository().Source().Create(&source, now, by, "create").Do(t.Context()).Err())
	sink := dummy.NewSink(sinkKey)
	require.NoError(t, apiScp.DefinitionRepository().Sink().Create(&sink, now, by, "create").Do(t.Context()).Err())

	return svc, sinkKey.SourceKey, apiScp
}

// The address of a source holds the secret which lets records into its sinks, so a person with custom roles only reads
// no address of a source which has a sink, in any answer which carries one.
func TestSourceAnswers_CustomRolesGetNoAddressOfASourceWithSinks(t *testing.T) {
	t.Parallel()

	svc, fedKey, apiScp := sourceWithSink(t)
	by := definition.ByFromToken(keboola.Token{ID: "1"})
	now := apiScp.Clock().Now()
	bareKey := key.SourceKey{BranchKey: fedKey.BranchKey, SourceID: "without-sinks"}
	bare := test.NewSource(bareKey)
	bare.Type, bare.HTTP = definition.SourceTypeOTLP, nil
	bare.OTLP = &definition.OTLPSource{Secret: strings.Repeat("s", 48)}
	require.NoError(t, apiScp.DefinitionRepository().Source().Create(&bare, now, by, "create").Do(t.Context()).Err())
	// An OTLP source with a sink: its block carries the secret on its own as well.
	fedOTLPKey := key.SourceKey{BranchKey: fedKey.BranchKey, SourceID: "otlp-with-sinks"}
	fedOTLP := test.NewSource(fedOTLPKey)
	fedOTLP.Type, fedOTLP.HTTP = definition.SourceTypeOTLP, nil
	fedOTLP.OTLP = &definition.OTLPSource{Secret: strings.Repeat("o", 48)}
	require.NoError(t, apiScp.DefinitionRepository().Source().Create(&fedOTLP, now, by, "create").Do(t.Context()).Err())
	sink := dummy.NewSink(key.SinkKey{SourceKey: fedOTLPKey, SinkID: "otlp-sink"})
	require.NoError(t, apiScp.DefinitionRepository().Sink().Create(&sink, now, by, "create").Do(t.Context()).Err())

	addresses := func(sources ...*api.Source) map[key.SourceID]bool {
		out := map[key.SourceID]bool{}
		for _, source := range sources {
			out[source.SourceID] = source.HTTP != nil || source.Otlp != nil
		}
		return out
	}
	person := sourceScope{token: customRoleToken(), key: fedKey}
	master := sourceScope{token: guestMasterToken(), key: fedKey}

	for _, tc := range []struct {
		scope sourceScope
		fed   bool
	}{{person, false}, {master, true}} {
		one, err := svc.GetSource(t.Context(), tc.scope, &api.GetSourcePayload{})
		require.NoError(t, err)
		assert.Equal(t, map[key.SourceID]bool{fedKey.SourceID: tc.fed}, addresses(one))

		list, err := svc.ListSources(t.Context(), tc.scope, &api.ListSourcesPayload{Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, map[key.SourceID]bool{fedKey.SourceID: tc.fed, "otlp-with-sinks": tc.fed, "without-sinks": true}, addresses(list.Sources...))
	}

	other := sourceScope{token: customRoleToken(), key: bareKey}
	one, err := svc.GetSource(t.Context(), other, &api.GetSourcePayload{})
	require.NoError(t, err)
	assert.NotNil(t, one.Otlp, "a source without sinks")

	for _, deleted := range []key.SourceKey{fedKey, fedOTLPKey, bareKey} {
		require.NoError(t, apiScp.DefinitionRepository().Source().SoftDelete(deleted, now, by).Do(t.Context()).Err())
	}
	for _, tc := range []struct {
		scope sourceScope
		fed   bool
	}{{person, false}, {master, true}} {
		list, err := svc.ListDeletedSources(t.Context(), tc.scope, &api.ListDeletedSourcesPayload{Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, map[key.SourceID]bool{fedKey.SourceID: tc.fed, "otlp-with-sinks": tc.fed, "without-sinks": true}, addresses(list.Sources...))
	}
}

// A master token is not limited, whatever else it says about custom roles.
func TestCustomRolesGuards_AMasterTokenIsNotLimited(t *testing.T) {
	t.Parallel()

	svc, key, _ := sourceWithSink(t)
	token := guestMasterToken()
	token.IsCustomRoleToken = true
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader("{}"))
	d := sourceScope{token: token, key: key, req: req}

	require.NoError(t, svc.refuseCustomRolesWithSinks(t.Context(), d.token, d.key, "a change"))
	one, err := svc.GetSource(t.Context(), d, &api.GetSourcePayload{})
	require.NoError(t, err)
	assert.NotNil(t, one.HTTP)
	// The test of a source with a sink which has no table fails later, not at the guard.
	func() {
		defer func() { _ = recover() }()
		_, err = svc.TestSource(t.Context(), d, nil, io.NopCloser(strings.NewReader("")))
		assert.False(t, errors.As(err, &svcerrors.ForbiddenError{}), "%v", err)
	}()
}
