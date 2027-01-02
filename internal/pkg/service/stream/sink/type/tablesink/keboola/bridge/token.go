package bridge

import (
	"context"
	"fmt"
	"time"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	serviceError "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/rollback"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

func (b *Bridge) deleteTokenOnSinkDeactivation() {
	b.plugins.Collection().OnSinkDeactivation(func(ctx context.Context, now time.Time, by definition.By, original, sink *definition.Sink) error {
		if b.isKeboolaTableSink(sink) {
			record, err := b.sinkRecord(ctx, sink.SinkKey)
			if err != nil {
				return err
			}
			if record != nil {
				if !record.Ended {
					op.AtomicOpCtxFrom(ctx).AddFrom(b.endRecordOnCommit(*record))
				}
				stored, err := b.schema.Token().ForSink(sink.SinkKey).GetOrNil(b.client).Do(ctx).ResultOrErr()
				if err != nil || stored == nil {
					return err
				}
			}

			// A person with custom roles only may not delete a token, Connection does it for the sink.
			if b.records != nil && RecordPersonFrom(ctx).CustomOnly {
				stored, err := b.schema.Token().ForSink(sink.SinkKey).GetOrNil(b.client).Do(ctx).ResultOrErr()
				if err != nil || stored == nil {
					return err
				}
				op.AtomicOpCtxFrom(ctx).AddFrom(b.retireTokenOnCommit(*stored))
				return nil
			}

			api, err := b.apiProvider.APIFromContext(ctx)
			if err != nil {
				return err
			}

			op.AtomicOpCtxFrom(ctx).AddFrom(b.deleteToken(api, sink.SinkKey))
		}
		return nil
	})
}

func (b *Bridge) deleteToken(api *keboola.AuthorizedAPI, sinkKey key.SinkKey) *op.AtomicOp[op.NoResult] {
	var oldToken keboolasink.Token
	return op.Atomic(b.client, &op.NoResult{}).
		Read(func(ctx context.Context) op.Op {
			return b.schema.Token().ForSink(sinkKey).GetOrErr(b.client).WithResultTo(&oldToken)
		}).
		Write(func(ctx context.Context) op.Op {
			// A write can be refused, so the token is deleted in Storage only once it is committed.
			forget := op.Txn(b.client).Then(b.schema.Token().ForSink(sinkKey).Delete(b.client))
			return onCommit(forget, func() {
				tokenID := oldToken.ID()
				ctx = ctxattr.ContextWith(ctx, attribute.String("token.ID", tokenID))
				b.logger.Info(ctx, "deleting token")
				if err := api.DeleteTokenRequest(tokenID).SendOrErr(ctx); err != nil {
					// ErrorOp is not critical, log it only
					err = errors.Errorf(`cannot delete token: %w`, err)
					b.logger.Warn(ctx, err.Error())
					return
				}

				b.logger.Info(ctx, "deleted token")
			})
		})
}

// tokenForSink returns the token a file of the sink is opened with, and the Storage API which may carry it.
func (b *Bridge) tokenForSink(ctx context.Context, now time.Time, sink definition.Sink) (keboola.Token, *keboola.PublicAPI, error) {
	record, err := b.sinkRecord(ctx, sink.SinkKey)
	if err != nil {
		return keboola.Token{}, nil, err
	}

	planned := plannedFor(ctx, sink.SinkKey)
	switch {
	case planned != nil && planned.record != nil:
		token, err := b.attachRecord(ctx, sink.SinkKey, planned, record)
		if err != nil {
			return keboola.Token{}, nil, err
		}
		return token, b.records.api, nil
	case planned != nil:
		// A new sink with the key of a deleted one starts over.
		op.AtomicOpCtxFrom(ctx).Write(func(context.Context) op.Op {
			return b.schema.SinkRecord().ForSink(sink.SinkKey).Delete(b.client)
		})
	case record != nil:
		if record.BucketID != sink.Table.Keboola.TableID.BucketID {
			return keboola.Token{}, nil, serviceError.NewBadRequestError(
				errors.New("the target bucket of this sink, which runs on an authority record, cannot be changed by this operation"),
			)
		}
		token, err := b.recordToken(ctx, *record)
		if err != nil {
			return keboola.Token{}, nil, err
		}
		return token, b.records.api, nil
	}

	token, err := b.storedTokenForSink(ctx, now, sink)
	return token, b.publicAPI, err
}

// storedTokenForSink returns the Storage token which is kept for a sink without a record.
func (b *Bridge) storedTokenForSink(ctx context.Context, now time.Time, sink definition.Sink) (keboola.Token, error) {

	// Get token from database, if any.
	// The token is scoped to the sink bucket,
	// but an API operation can modify the target bucket,
	// then a new token must be generated.
	var existingToken *keboolasink.Token
	if !sink.CreatedAt().Time().Equal(now) {
		err := b.schema.Token().ForSink(sink.SinkKey).GetOrNil(b.client).WithResultTo(&existingToken).Do(ctx).Err()
		if err != nil {
			return keboola.Token{}, err
		}
	}

	// Prepare encryption metadata, the same as storedTokenValue uses
	metadata := cloudencrypt.Metadata{"sink": sink.String()}

	// Use token from the database, if the operation is not called from the API,
	// so no modification of the sink target bucket is expected and the token should work.
	api, err := b.apiProvider.APIFromContext(ctx)
	if err != nil {
		if existingToken == nil {
			// Operation is not called from the API and there is no token in the database.
			return keboola.Token{}, serviceError.NewResourceNotFoundError("sink token", sink.String(), "database")
		}

		// Operation is not called from the API and there is a token in the database, so we are using the token.
		return b.storedTokenValue(ctx, *existingToken)
	}

	if RecordPersonFrom(ctx).CustomOnly {
		return keboola.Token{}, serviceError.NewForbiddenError(errors.New("custom roles cannot give a sink a stored token"))
	}

	// Operation is called from the API (for example sink create/update), so we are creating a new token and deleting the old one,
	// if present, because the target bucket could have changed, and the old token would not work.
	name := fmt.Sprintf("[_internal] Stream Sink %s/%s", sink.SourceID, sink.SinkID)
	bucketID := sink.Table.Keboola.TableID.BucketID
	ctx = ctxattr.ContextWith(
		ctx,
		attribute.String("token.name", name),
		attribute.String("token.bucketID", bucketID.String()),
	)

	// Create new token based on the token from API authorization.
	var newToken keboolasink.Token
	b.logger.Info(ctx, "creating token")
	result, err := api.
		CreateTokenRequest(
			// Max length of description is 255 characters, this will be at most sourceID (48) + sinkID (48) + extra chars (24) = 120 characters.
			keboola.WithDescription(name),
			keboola.WithBucketPermissions(keboola.BucketPermissions{bucketID: keboola.BucketPermissionWrite}),
			keboola.WithCanReadAllFileUploads(true),
		).
		WithOnError(func(ctx context.Context, err error) error {
			// Improve error message, log warning
			err = errors.Errorf(`cannot create token: %w`, err)
			b.logger.Warn(ctx, err.Error())
			return err
		}).
		Send(ctx)
	if err != nil {
		return keboola.Token{}, err
	}

	// Register rollback
	rollback.FromContext(ctx).Add(func(ctx context.Context) error {
		b.logger.Info(ctx, "rollback: deleting token")
		return api.DeleteTokenRequest(result.ID).SendOrErr(ctx)
	})

	// Update atomic operation
	newToken = keboolasink.Token{
		SinkKey: sink.SinkKey,
		TokenID: result.ID,
	}

	if b.tokenEncryptor != nil {
		// Encrypt token
		ciphertext, err := b.tokenEncryptor.Encrypt(ctx, *result, metadata)
		if err != nil {
			return keboola.Token{}, err
		}
		newToken.EncryptedToken = string(ciphertext)
	} else {
		newToken.Token = result
	}

	op.AtomicOpCtxFrom(ctx).AddFrom(op.Atomic(b.client, &newToken).
		// Save token to database, and delete the old one once that is committed
		Write(func(ctx context.Context) op.Op {
			save := op.Txn(b.client).Then(b.schema.Token().ForSink(sink.SinkKey).Put(b.client, newToken))
			if existingToken == nil {
				return save
			}

			return onCommit(save, func() {
				tokenID := existingToken.ID()
				ctx = ctxattr.ContextWith(ctx, attribute.String("token.ID", tokenID))
				b.logger.Info(ctx, "deleting old token")
				if err := api.DeleteTokenRequest(tokenID).SendOrErr(ctx); err != nil {
					// ErrorOp is not critical, log it only
					err = errors.Errorf(`cannot delete old token: %w`, err)
					b.logger.Warn(ctx, err.Error())
					return
				}

				b.logger.Info(ctx, "deleted old token")
			})
		}),
	)

	b.logger.Info(ctx, "created token")
	return *result, nil
}
