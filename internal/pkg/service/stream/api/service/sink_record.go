package service

import (
	"context"

	"github.com/keboola/go-utils/pkg/deepcopy"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	commonDeps "github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolaSinkBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
)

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

	writeCtx, finish, err := s.sinks.PrepareSinkRecords(ctx, api, keboolaSinkBridge.RecordPersonFrom(ctx), list)
	if err != nil {
		return err
	}
	if err := write(writeCtx); err != nil {
		return err
	}
	finish(ctx)
	return nil
}

// retargetedSink is the sink as an update leaves it. A change of a stopped sink opens a file too, so it needs its
// credential like a running one.
func (s *service) retargetedSink(k key.SinkKey, update func(definition.Sink) (definition.Sink, error)) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
		if err != nil {
			return nil, err
		}
		updated, err := update(deepcopy.Copy(sink).(definition.Sink))
		if err != nil {
			return nil, err
		}
		return []keboolaSinkBridge.SinkChange{{Sink: updated}}, nil
	}
}

// rolledBackSink is the sink with the target of the version.
func (s *service) rolledBackSink(k key.SinkKey, number definition.VersionNumber) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
		if err != nil {
			return nil, err
		}
		version, err := s.definition.Sink().Version(k, number).Do(ctx).ResultOrErr()
		if err != nil {
			return nil, err
		}
		// the write restores what the version holds and leaves the sink running or stopped as it is
		version.Switchable = sink.Switchable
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

// undeletedSink is the sink which undeleting it brings back: one which was deleted on its own. A disabled one opens a
// file too, so it needs its credential like any other.
func (s *service) undeletedSink(k key.SinkKey) sinkChanges {
	return func(ctx context.Context) ([]keboolaSinkBridge.SinkChange, error) {
		sink, err := s.definition.Sink().GetDeleted(k).Do(ctx).ResultOrErr()
		if err != nil || !sink.IsDeletedDirectly() {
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

// sinksUndeletedWithSource are the sinks which undeleting the source brings back, the disabled ones too.
func (s *service) sinksUndeletedWithSource(source key.SourceKey) sinkChanges {
	return func(ctx context.Context) (changes []keboolaSinkBridge.SinkChange, err error) {
		sinks, err := s.definition.Sink().ListDeleted(source).Do(ctx).All()
		if err != nil {
			return nil, err
		}
		for _, sink := range sinks {
			if !sink.IsDeletedDirectly() {
				changes = append(changes, keboolaSinkBridge.SinkChange{Sink: sink, Activates: true})
			}
		}
		return changes, nil
	}
}
