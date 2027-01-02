package bridge

import (
	"context"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

const (
	recordPageSize = 1000
	originSink     = "stream-sink"
)

// ownsProject reports whether the node cleans up the project; the work is split between the nodes.
type ownsProject func(projectID keboola.ProjectID) (bool, error)

// cleanupCalls says how far a clean-up goes with its calls to Connection. One which runs while sinks are locked stops
// after the first failed call; the periodic one tries every entry until its time is up, so that an entry which always
// fails does not keep the others waiting.
type cleanupCalls struct {
	stopOnFailure bool
	failed        bool
}

func (c *cleanupCalls) over(ctx context.Context) bool {
	return ctx.Err() != nil || (c.stopOnFailure && c.failed)
}

func (c *cleanupCalls) note(err error) {
	c.failed = c.failed || err != nil
}

// CleanSinkRecords finishes what the writes of sinks left over: it revokes ended records, has old tokens retired and
// revokes the records which no sink of Stream has named for a while, which a crash between a create and its write
// leaves behind.
func (b *Bridge) CleanSinkRecords(ctx context.Context, owns ownsProject) error {
	if b.records == nil {
		return nil
	}

	calls := &cleanupCalls{}
	errs := errors.NewMultiError()
	if err := b.endPendingRecords(ctx, owns, calls); err != nil {
		errs.Append(err)
	}
	if err := b.retirePendingTokens(ctx, owns, calls); err != nil {
		errs.Append(err)
	}
	if err := b.revokeOrphans(ctx, owns, calls); err != nil {
		errs.Append(err)
	}
	return errs.ErrorOrNil()
}

func (b *Bridge) endPendingRecords(ctx context.Context, owns ownsProject, calls *cleanupCalls) error {
	pending, err := b.schema.SinkRecordEnd().GetAll(b.client).Do(ctx).All()
	if err != nil {
		return err
	}
	for _, record := range pending {
		owned, err := owns(record.ProjectID)
		if err != nil {
			return err
		}
		if owned && !calls.over(ctx) {
			calls.note(b.endRecord(ctx, record)) // logged, and tried again by the next run
		}
	}
	return nil
}

func (b *Bridge) retirePendingTokens(ctx context.Context, owns ownsProject, calls *cleanupCalls) error {
	pending, err := b.schema.SinkOldToken().GetAll(b.client).Do(ctx).All()
	if err != nil {
		return err
	}
	for _, old := range pending {
		owned, err := owns(old.ProjectID)
		if err != nil {
			return err
		}
		if owned && !calls.over(ctx) {
			calls.note(b.retireToken(ctx, old)) // logged, and tried again by the next run
		}
	}
	return nil
}

// revokeOrphans lists the records of Connection first and reads the sinks after, so a record written in between is
// found. A record which no sink names is marked with the time it was first seen like that, and revoked once the mark
// is older than the grace time. Without its marks, as after a loss of etcd, the count starts again.
func (b *Bridge) revokeOrphans(ctx context.Context, owns ownsProject, calls *cleanupCalls) error {
	listed, err := b.listSinkRecords(ctx)
	if err != nil {
		return err
	}

	named := map[int]bool{}
	for _, prefix := range []etcdop.PrefixT[keboolasink.SinkRecord]{b.schema.SinkRecord().PrefixT, b.schema.SinkRecordEnd().PrefixT} {
		stored, err := prefix.GetAll(b.client).Do(ctx).All()
		if err != nil {
			return err
		}
		for _, record := range stored {
			named[record.RecordID] = true
		}
	}

	stored, err := b.schema.SinkRecordOrphan().GetAll(b.client).Do(ctx).All()
	if err != nil {
		return err
	}
	marks := map[int]keboolasink.OrphanRecord{}
	for _, mark := range stored {
		marks[mark.RecordID] = mark
	}

	now := b.clock.Now()
	for _, record := range listed {
		mark, marked := marks[record.ID]
		delete(marks, record.ID)

		projectID := keboola.ProjectID(record.ProjectID)
		owned, err := owns(projectID)
		if err != nil {
			return err
		}
		if !owned {
			continue
		}

		key := b.schema.SinkRecordOrphan().ForRecord(projectID, record.ID)
		switch {
		case named[record.ID]:
			if marked {
				err = key.Delete(b.client).Do(ctx).Err()
			}
		case !marked:
			// Another node may mark it at the same time, the first mark counts.
			mark = keboolasink.OrphanRecord{ProjectID: projectID, RecordID: record.ID, FirstSeen: utctime.From(now)}
			err = key.PutIfNotExists(b.client, mark).Do(ctx).Err()
		case now.Sub(mark.FirstSeen.Time()) >= b.config.Records.OrphanGrace && !calls.over(ctx):
			b.logger.Infof(ctx, `revoking the authority record "%d" of project "%d", no sink names it`, record.ID, projectID)
			err = b.records.client.Revoke(ctx, record.ID)
			calls.note(err)
			if err != nil {
				b.logger.Warnf(ctx, `cannot revoke the authority record "%d": %s`, record.ID, err)
				continue
			}
			err = key.Delete(b.client).Do(ctx).Err()
		}
		if err != nil {
			return err
		}
	}

	// What is left are marks of records which Connection lists no more.
	for _, mark := range marks {
		owned, err := owns(mark.ProjectID)
		if err != nil {
			return err
		}
		if !owned {
			continue
		}
		if err := b.schema.SinkRecordOrphan().ForRecord(mark.ProjectID, mark.RecordID).Delete(b.client).Do(ctx).Err(); err != nil {
			return err
		}
	}
	return nil
}

// listSinkRecords returns the active records of sinks of every project.
func (b *Bridge) listSinkRecords(ctx context.Context) (listed []records.Record, err error) {
	for afterID := 0; ; {
		page, err := b.records.client.ListAll(ctx, afterID, recordPageSize)
		if err != nil {
			return nil, errors.Errorf("cannot list the authority records of sinks: %w", err)
		}
		for _, record := range page {
			afterID = max(afterID, record.ID)
			if record.Origin == originSink {
				listed = append(listed, record)
			}
		}
		if len(page) < recordPageSize {
			return listed, nil
		}
	}
}
