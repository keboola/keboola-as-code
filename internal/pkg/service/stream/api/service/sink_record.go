package service

import (
	"context"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolaSinkBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
)

// recordPersonCtxKey holds the keboolaSinkBridge.RecordPerson of a request. It reaches the task of the request with
// its context, and goes nowhere else: it carries the credential of the person.
type recordPersonCtxKey struct{}

// recordPerson proves the person of a request to Connection. A person with custom roles only is proven by their own
// programmatic token; everybody else by the Storage token of the request, which is the one a sink is created with.
func recordPerson(token keboola.Token, sent string) keboolaSinkBridge.RecordPerson {
	person := keboolaSinkBridge.RecordPerson{
		Proof:      records.Proof{StorageToken: token.Token},
		CustomOnly: isCustomRolesOnly(token),
	}
	if person.CustomOnly && commonDeps.IsProgrammaticToken(sent) {
		person.Proof = records.Proof{Bearer: sent}
	}
	return person
}

// sinkChanges lists the sinks a write opens files for, read under the lock of the sinks.
type sinkChanges func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error)

type sinkRecordsOfWrite struct {
	api     *keboola.AuthorizedAPI
	changes sinkChanges
}

// withSinkRecords creates the authority records the write needs, runs the write with them and revokes those it did not
// take. Call it under the lock of the sinks.
func (s *service) withSinkRecords(
	ctx context.Context, api *keboola.AuthorizedAPI, changes sinkChanges, write func(context.Context) error,
) error {
	list, err := changes(ctx)
	if err != nil {
		return err
	}

	person, _ := ctx.Value(recordPersonCtxKey{}).(keboolaSinkBridge.RecordPerson)
	writeCtx, finish, err := s.sinks.PrepareSinkRecords(ctx, api, person, list)
	if err != nil {
		return err
	}
	if err := write(writeCtx); err != nil {
		return err
	}
	finish(ctx)
	return nil
}

// retargetedSink is the sink as an update leaves it, when it is running.
func (s *service) retargetedSink(k key.SinkKey, update func(definition.Sink) (definition.Sink, error)) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
		if err != nil || !sink.IsEnabled() {
			return nil, err
		}
		updated, err := update(sink)
		if err != nil {
			return nil, err
		}
		return []keboolaSinkBridge.SinkChange{{Sink: updated}}, nil
	}
}

// rolledBackSink is the sink with the target of the version, when it is running.
func (s *service) rolledBackSink(k key.SinkKey, number definition.VersionNumber) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
		if err != nil || !sink.IsEnabled() {
			return nil, err
		}
		version, err := s.definition.Sink().Version(k, number).Do(ctx).ResultOrErr()
		if err != nil {
			return nil, err
		}
		return []keboolaSinkBridge.SinkChange{{Sink: version}}, nil
	}
}

// enabledSink is the sink which enabling it starts: one which is disabled on its own.
func (s *service) enabledSink(k key.SinkKey) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
		if err != nil || !sink.IsDisabledDirectly() {
			return nil, err
		}
		return []keboolaSinkBridge.SinkChange{{Sink: sink, Activates: true}}, nil
	}
}

// undeletedSink is the sink which undeleting it starts: one which was deleted on its own and was not disabled.
func (s *service) undeletedSink(k key.SinkKey) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().GetDeleted(k).Do(ctx).ResultOrErr()
		if err != nil || !sink.IsDeletedDirectly() || sink.IsDisabled() {
			return nil, err
		}
		return []keboolaSinkBridge.SinkChange{{Sink: sink, Activates: true}}, nil
	}
}

// sinksEnabledWithSource are the sinks which enabling the source starts: those its disabling stopped.
func (s *service) sinksEnabledWithSource(source key.SourceKey) sinkChanges {
	return func(ctx context.Context) (changes []keboolaSinkBridge.SinkChange, err error) {
		sinks, err := s.definition.Sink().List(source).Do(ctx).All()
		if err != nil {
			return nil, err
		}
		for _, sink := range sinks {
			if sink.IsDisabled() && !sink.IsDisabledDirectly() {
				changes = append(changes, keboolaSinkBridge.SinkChange{Sink: sink, Activates: true})
			}
		}
		return changes, nil
	}
}

// sinksUndeletedWithSource are the sinks which undeleting the source starts.
func (s *service) sinksUndeletedWithSource(source key.SourceKey) sinkChanges {
	return func(ctx context.Context) (changes []keboolaSinkBridge.SinkChange, err error) {
		sinks, err := s.definition.Sink().ListDeleted(source).Do(ctx).All()
		if err != nil {
			return nil, err
		}
		for _, sink := range sinks {
			if !sink.IsDeletedDirectly() && !sink.IsDisabled() {
				changes = append(changes, keboolaSinkBridge.SinkChange{Sink: sink, Activates: true})
			}
		}
		return changes, nil
	}
}
