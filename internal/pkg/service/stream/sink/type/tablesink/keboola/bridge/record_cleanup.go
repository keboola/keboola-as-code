package bridge

import (
	"context"
	"time"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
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

// CleanSinkRecords finishes what the writes of sinks left over: it revokes ended records, has old tokens retired and
// revokes the records which no sink of Stream names, which a crash between a create and its write leaves behind.
func (b *Bridge) CleanSinkRecords(ctx context.Context, owns ownsProject) error {
	if b.records == nil {
		return nil
	}

	errs := errors.NewMultiError()
	if err := b.endPendingRecords(ctx, owns); err != nil {
		errs.Append(err)
	}
	if err := b.retirePendingTokens(ctx, owns); err != nil {
		errs.Append(err)
	}
	if err := b.revokeOrphans(ctx, owns); err != nil {
		errs.Append(err)
	}
	return errs.ErrorOrNil()
}

func (b *Bridge) endPendingRecords(ctx context.Context, owns ownsProject) error {
	pending, err := b.schema.SinkRecordEnd().GetAll(b.client).Do(ctx).All()
	if err != nil {
		return err
	}
	for _, record := range pending {
		owned, err := owns(record.ProjectID)
		if err != nil {
			return err
		}
		if owned {
			b.endRecord(ctx, record)
		}
	}
	return nil
}

func (b *Bridge) retirePendingTokens(ctx context.Context, owns ownsProject) error {
	pending, err := b.schema.SinkOldToken().GetAll(b.client).Do(ctx).All()
	if err != nil {
		return err
	}
	for _, old := range pending {
		owned, err := owns(old.ProjectID)
		if err != nil {
			return err
		}
		if owned {
			b.retireToken(ctx, old)
		}
	}
	return nil
}

// revokeOrphans lists the records of Connection first and reads the sinks after, so a record written in between is
// found. A record younger than the orphan age may belong to a task which has not written yet.
func (b *Bridge) revokeOrphans(ctx context.Context, owns ownsProject) error {
	var candidates []records.Record
	oldest := b.clock.Now().Add(-b.config.Records.OrphanAge)
	for afterID := 0; ; {
		page, err := b.records.client.ListAll(ctx, afterID, recordPageSize)
		if err != nil {
			return errors.Errorf("cannot list the authority records of sinks: %w", err)
		}
		for _, record := range page {
			afterID = max(afterID, record.ID)
			created, err := time.Parse(time.RFC3339, record.Created)
			if err != nil {
				return errors.Errorf(`cannot read when the record "%d" was created: %w`, record.ID, err)
			}
			if record.Origin == originSink && created.Before(oldest) {
				candidates = append(candidates, record)
			}
		}
		if len(page) < recordPageSize {
			break
		}
	}
	if len(candidates) == 0 {
		return nil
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

	for _, record := range candidates {
		if named[record.ID] {
			continue
		}
		owned, err := owns(keboola.ProjectID(record.ProjectID))
		if err != nil {
			return err
		}
		if !owned {
			continue
		}
		b.logger.Infof(ctx, `revoking the authority record "%d" of project "%d", no sink names it`, record.ID, record.ProjectID)
		if err := b.records.client.Revoke(ctx, record.ID); err != nil {
			b.logger.Warnf(ctx, `cannot revoke the authority record "%d": %s`, record.ID, err)
		}
	}
	return nil
}
