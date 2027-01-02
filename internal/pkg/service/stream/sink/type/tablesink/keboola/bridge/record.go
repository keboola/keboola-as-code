package bridge

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/idgenerator"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

const holderKeyNonce = 32

// RecordPerson is who changes sinks, as the records of sinks see them.
type RecordPerson struct {
	// Proof is sent to Connection with the request for a record. It is never stored or logged.
	Proof records.Proof
	// CustomOnly is a person who has custom roles only: a sink they create runs on a record.
	CustomOnly bool
}

// SinkChange is a sink a write will open a file for.
type SinkChange struct {
	// Sink is the sink as it will be after the write.
	Sink definition.Sink
	// New marks a sink which is being created.
	New bool
	// Activates marks a write which enables or undeletes the sink.
	Activates bool
}

type recordPersonCtxKey struct{}

// ContextWithRecordPerson keeps who changes sinks with the context of the request. It is not stored anywhere else: it
// carries the credential of the person.
func ContextWithRecordPerson(ctx context.Context, person RecordPerson) context.Context {
	return context.WithValue(ctx, recordPersonCtxKey{}, person)
}

// RecordPersonFrom is the person of the request, nobody outside of one.
func RecordPersonFrom(ctx context.Context) RecordPerson {
	person, _ := ctx.Value(recordPersonCtxKey{}).(RecordPerson)
	return person
}

type recordPlanCtxKey struct{}

// recordPlan says what each prepared sink runs on after the write.
type recordPlan map[key.SinkKey]*plannedRecord

type plannedRecord struct {
	// record is nil for a sink which goes on with a stored token and leaves the record of a deleted sink behind.
	record *keboolasink.SinkRecord
	// attached is set once the write takes the record.
	attached bool
}

func plannedFor(ctx context.Context, sinkKey key.SinkKey) *plannedRecord {
	plan, _ := ctx.Value(recordPlanCtxKey{}).(recordPlan)
	return plan[sinkKey]
}

// PrepareSinkRecords creates the records which a write of the sinks needs, before the write, as the person who asks for
// it. The write, run with the returned context, stores the records in its own transaction. finish revokes the records
// the write did not take, and is called once the write succeeded; a failed operation revokes them by its rollback.
//
// A sink gets a record when it has one already, or when a person with custom roles only creates or changes it and
// records are switched on. Every other sink goes on with a stored token.
//
// The caller holds the lock of the sinks of the source.
func (b *Bridge) PrepareSinkRecords(
	ctx context.Context, api *keboola.AuthorizedAPI, person RecordPerson, changes []SinkChange,
) (context.Context, func(context.Context), error) {
	plan := recordPlan{}
	for _, change := range changes {
		sink := change.Sink
		if !b.isKeboolaTableSink(&sink) {
			continue
		}

		current, err := b.sinkRecord(ctx, sink.SinkKey)
		if err != nil {
			return ctx, nil, err
		}

		var need bool
		moves := person.CustomOnly && b.records != nil && b.config.Records.MoveEnabled
		switch {
		case change.New:
			need = moves
			if !need && current != nil {
				plan[sink.SinkKey] = &plannedRecord{}
			}
		case current != nil:
			need = change.Activates || current.Ended || current.BucketID != sink.Table.Keboola.TableID.BucketID
		default:
			// The person may not create a token, so a stored-token sink they change moves to a record.
			need = moves
		}
		if !need {
			continue
		}

		record, err := b.createRecord(ctx, api, person, sink)
		if err != nil {
			return ctx, nil, err
		}
		plan[sink.SinkKey] = &plannedRecord{record: &record}
	}

	finish := func(ctx context.Context) {
		for _, planned := range plan {
			if planned.record != nil && !planned.attached {
				if err := b.revokeUnused(ctx, *planned.record); err != nil {
					b.logger.Warnf(ctx, `cannot revoke the unused record of sink "%s": %s`, planned.record.SinkKey, err)
				}
			}
		}
	}

	return context.WithValue(ctx, recordPlanCtxKey{}, plan), finish, nil
}

// createRecord creates the bucket and the table as the person, so Storage decides whether they may, and then the record.
func (b *Bridge) createRecord(
	ctx context.Context, api *keboola.AuthorizedAPI, person RecordPerson, sink definition.Sink,
) (keboolasink.SinkRecord, error) {
	if b.records == nil {
		return keboolasink.SinkRecord{}, errors.Errorf(`sink "%s" runs on an authority record, which is not configured`, sink.SinkKey)
	}

	tableKey := keboola.TableKey{BranchID: sink.BranchID, TableID: sink.Table.Keboola.TableID}
	if err := b.ensureBucketExists(ctx, api, tableKey.BucketKey()); err != nil {
		return keboolasink.SinkRecord{}, err
	}
	if err := b.ensureTableExists(ctx, api, tableKey, sink); err != nil {
		return keboolasink.SinkRecord{}, err
	}

	request := records.CreateRequest{
		ProjectID: int(sink.ProjectID),
		BranchID:  int(sink.BranchID),
		SourceID:  sink.SourceID.String(),
		SinkID:    sink.SinkID.String(),
		TableID:   sink.Table.Keboola.TableID.String(),
		HolderKey: fmt.Sprintf("%s/%s", sink.SinkKey, idgenerator.Random(holderKeyNonce)),
	}
	created, err := b.records.client.Create(ctx, request, person.Proof)
	// A lost answer is asked again under the same key, which answers the record the first call made.
	if err != nil && !records.IsRefused(err) && ctx.Err() == nil {
		created, err = b.records.client.Create(ctx, request, person.Proof)
	}
	// Records which wait to be ended, or which no sink has named for the grace time, count against the limit, so they go
	// before it is reported. A younger unnamed one stays.
	if records.IsLimitReached(err) {
		owns := func(projectID keboola.ProjectID) (bool, error) { return projectID == sink.ProjectID, nil }
		// A replaced or stopped record whose revoke failed still counts, and is named by its entry.
		calls := &cleanupCalls{stopOnFailure: true}
		if err := b.endPendingRecords(ctx, owns, calls); err != nil {
			b.logger.Warnf(ctx, "cannot end the records of sinks which wait for it: %s", err)
		}
		if err := b.revokeOrphans(ctx, owns, calls); err != nil {
			b.logger.Warnf(ctx, "cannot clean up the records of sinks: %s", err)
		}
		created, err = b.records.client.Create(ctx, request, person.Proof)
	}
	if err != nil {
		b.logger.Warnf(ctx, `cannot create the authority record of sink "%s": %s`, sink.SinkKey, err)
		return keboolasink.SinkRecord{}, userError(err)
	}

	record := keboolasink.SinkRecord{SinkKey: sink.SinkKey, RecordID: created.ID, BucketID: sink.Table.Keboola.TableID.BucketID}
	rollback.FromContext(ctx).Add(func(ctx context.Context) error {
		return b.revokeUnused(ctx, record)
	})
	return record, nil
}

// revokeUnused ends a record which was prepared and is not the record of its sink. An operation which failed may have
// been written all the same, so the sink is asked first; when it cannot be, the record stays for the clean-up.
func (b *Bridge) revokeUnused(ctx context.Context, record keboolasink.SinkRecord) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.config.Records.Timeout)
	defer cancel()

	current, err := b.sinkRecord(ctx, record.SinkKey)
	if err != nil {
		return err
	}
	if current != nil && current.RecordID == record.RecordID {
		return nil
	}
	return b.records.client.Revoke(ctx, record.RecordID)
}

// attachRecord gives the sink its prepared record in the transaction of the write, and ends the replaced one once that
// is committed.
func (b *Bridge) attachRecord(
	ctx context.Context, sinkKey key.SinkKey, planned *plannedRecord, current *keboolasink.SinkRecord,
) (keboola.Token, error) {
	record := *planned.record
	token, err := b.recordToken(ctx, record)
	if err != nil {
		return keboola.Token{}, err
	}

	replaced := current
	if replaced != nil && (replaced.Ended || replaced.RecordID == record.RecordID) {
		replaced = nil
	}
	// The stored token of a sink which moves is given up in the same transaction, and only after the mint above.
	stored, err := b.schema.Token().ForSink(sinkKey).GetOrNil(b.client).Do(ctx).ResultOrErr()
	if err != nil {
		return keboola.Token{}, err
	}
	op.AtomicOpCtxFrom(ctx).AddFrom(b.writeRecord(record, replaced))
	if stored != nil {
		op.AtomicOpCtxFrom(ctx).AddFrom(b.retireTokenOnCommit(*stored))
	}
	planned.attached = true
	return token, nil
}

// endRecordOnCommit marks the record of a deactivated sink as ended and revokes it once that is committed. The mark
// stays, so the sink is known to run on records when it is enabled again.
func (b *Bridge) endRecordOnCommit(record keboolasink.SinkRecord) *op.AtomicOp[op.NoResult] {
	ended := record
	ended.Ended = true
	return b.writeRecord(ended, &record)
}

// callsAfterCommit is shared by what one write asks of Connection once it is committed. The sinks of a source are
// locked meanwhile, so after the first failed call the rest is left to the clean-up, which reads the same entries.
type callsAfterCommit struct {
	failed atomic.Bool
}

type callsAfterCommitKey struct{}

func (callsAfterCommitKey) String() string {
	return "keboolaSinkRecordCalls"
}

// callsOfWrite is the state of the atomic operation which is being generated.
func callsOfWrite(ctx context.Context) *callsAfterCommit {
	store := op.AtomicOpCtxFrom(ctx)
	if calls, ok := store.Value(callsAfterCommitKey{}).(*callsAfterCommit); ok {
		return calls
	}
	calls := &callsAfterCommit{}
	store.SetValue(callsAfterCommitKey{}, calls)
	return calls
}

// writeRecord stores the record of a sink, and in the same transaction the record which is to be ended.
func (b *Bridge) writeRecord(record keboolasink.SinkRecord, toEnd *keboolasink.SinkRecord) *op.AtomicOp[op.NoResult] {
	return op.Atomic(b.client, &op.NoResult{}).
		Write(func(ctx context.Context) op.Op {
			ops := []op.Op{b.schema.SinkRecord().ForSink(record.SinkKey).Put(b.client, record)}
			if toEnd == nil {
				return op.Txn(b.client).Then(ops...)
			}
			ops = append(ops, b.schema.SinkRecordEnd().ForRecord(toEnd.SinkKey, toEnd.RecordID).Put(b.client, *toEnd))
			calls := callsOfWrite(ctx)
			return onCommit(op.Txn(b.client).Then(ops...), func() {
				if !calls.failed.Load() && b.endRecord(ctx, *toEnd) != nil {
					calls.failed.Store(true)
				}
			})
		})
}

// retireTokenOnCommit takes the stored token from the sink and has Connection delete it once that is committed.
func (b *Bridge) retireTokenOnCommit(token keboolasink.Token) *op.AtomicOp[op.NoResult] {
	old := keboolasink.OldToken{Token: token}
	return op.Atomic(b.client, &op.NoResult{}).
		Write(func(ctx context.Context) op.Op {
			calls := callsOfWrite(ctx)
			return onCommit(
				op.Txn(b.client).Then(
					b.schema.Token().ForSink(token.SinkKey).Delete(b.client),
					b.schema.SinkOldToken().ForToken(token.SinkKey, token.TokenID).Put(b.client, old),
				),
				func() {
					if !calls.failed.Load() && b.retireToken(ctx, old) != nil {
						calls.failed.Store(true)
					}
				},
			)
		})
}

// onCommit runs fn once the transaction, and with it the whole write, succeeded. A processor of an atomic operation
// does not do: it also runs for a write which failed on a lost lock.
func onCommit(txn *op.TxnOp[op.NoResult], fn func()) op.Op {
	return txn.OnSucceeded(func(*op.TxnResult[op.NoResult]) { fn() })
}

// retireToken has Connection delete the old token of a sink, within the deadline of ctx. A failure leaves the entry
// in place, to be tried later unless Connection says the token is not the one of the sink.
func (b *Bridge) retireToken(ctx context.Context, old keboolasink.OldToken) error {
	if b.records == nil || old.Refused {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, b.config.Records.Timeout)
	defer cancel()

	entry := b.schema.SinkOldToken().ForToken(old.SinkKey, old.TokenID)
	value, err := b.storedTokenValue(ctx, old.Token)
	if err == nil {
		err = b.records.client.RetireOldToken(
			ctx, int(old.ProjectID), old.SourceID.String(), old.SinkID.String(), value.Token,
		)
	}
	switch {
	case records.IsNotSinkToken(err):
		b.logger.Errorf(
			ctx, `the stored token "%s" of sink "%s" is not the token of the sink and stays in the project, check it`,
			old.TokenID, old.SinkKey,
		)
		old.Refused = true
		err = entry.Put(b.client, old).Do(ctx).Err()
	case err == nil:
		err = entry.Delete(b.client).Do(ctx).Err()
	}
	if err != nil {
		b.logger.Warnf(ctx, `cannot retire the old token of sink "%s", it is tried later: %s`, old.SinkKey, err)
	}
	return err
}

// endRecord revokes a record which no sink runs on any more, within the deadline of ctx. A failure leaves the entry
// to be ended in place.
func (b *Bridge) endRecord(ctx context.Context, record keboolasink.SinkRecord) error {
	if b.records == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, b.config.Records.Timeout)
	defer cancel()

	// Connection answers a repeated revoke with success.
	if err := b.records.client.Revoke(ctx, record.RecordID); err != nil {
		b.logger.Warnf(ctx, `cannot revoke the record of sink "%s", it is tried later: %s`, record.SinkKey, err)
		return err
	}
	b.records.tokens.Forget(record.RecordID)
	if err := b.schema.SinkRecordEnd().ForRecord(record.SinkKey, record.RecordID).Delete(b.client).Do(ctx).Err(); err != nil {
		b.logger.Warnf(ctx, `cannot forget the revoked record of sink "%s": %s`, record.SinkKey, err)
	}
	return nil
}

// PurgeSinkRecords drops what is kept about the records of the sinks of a source which is erased. The records are
// revoked by the deactivation of the sinks, and what still waits for that stays.
func (b *Bridge) PurgeSinkRecords(source key.SourceKey) *op.AtomicOp[op.NoResult] {
	return op.Atomic(b.client, &op.NoResult{}).
		Write(func(context.Context) op.Op {
			return b.schema.SinkRecord().InSource(source).DeleteAll(b.client)
		})
}
