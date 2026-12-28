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
			op.AtomicOpCtxFrom(ctx).AddFrom(b.deleteToken(sink.SinkKey))
		}
		return nil
	})
}

func (b *Bridge) deleteToken(sinkKey key.SinkKey) *op.AtomicOp[op.NoResult] {
	var oldToken keboolasink.Token
	return op.Atomic(b.client, &op.NoResult{}).
		Read(func(ctx context.Context) op.Op {
			return b.schema.Token().ForSink(sinkKey).GetOrErr(b.client).WithResultTo(&oldToken)
		}).
		// The record is kept until the token is gone.
		Write(func(ctx context.Context) op.Op {
			return op.Txn(b.client).Merge(
				b.schema.Token().ForSink(sinkKey).Delete(b.client),
				b.schema.TokenRemoval().ForToken(sinkKey, oldToken.ID()).Put(b.client, oldToken),
			)
		}).
		AddProcessor(func(ctx context.Context, r *op.Result[op.NoResult]) {
			if r.Err() == nil {
				b.removeRecorded(ctx, oldToken, "token")
			}
		})
}

func (b *Bridge) tokenForSink(ctx context.Context, now time.Time, sink definition.Sink) (keboola.Token, error) {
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

	// Prepare encryption metadata
	metadata := cloudencrypt.Metadata{"sink": sink.String()}

	// Use token from the database, if the operation is not called from the API,
	// so no modification of the sink target bucket is expected and the token should work.
	api, err := b.apiProvider.APIFromContext(ctx)
	if err != nil {
		if existingToken == nil {
			// Operation is not called from the API and there is no token in the database.
			return keboola.Token{}, serviceError.NewResourceNotFoundError("sink token", sink.String(), "database")
		}

		// Decrypt token
		token, err := existingToken.DecryptToken(ctx, b.tokenEncryptor, metadata)
		if err != nil {
			b.logger.Errorf(ctx, "cannot decrypt token: %s", err)
			if existingToken.Token == nil {
				return keboola.Token{}, errors.Wrap(err, "token decryption failed and unencrypted token is missing")
			}
			token = *existingToken.Token
		}

		// Operation is not called from the API and there is a token in the database, so we are using the token.
		return token, nil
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
		return b.rollbackToken(ctx, sink.SinkKey, *result, metadata)
	})

	// Update atomic operation
	newToken, err = b.storedToken(ctx, sink.SinkKey, *result, metadata)
	if err != nil {
		return keboola.Token{}, err
	}

	op.AtomicOpCtxFrom(ctx).AddFrom(op.Atomic(b.client, &newToken).
		// Save token to database
		Write(func(ctx context.Context) op.Op {
			put := b.schema.Token().ForSink(sink.SinkKey).Put(b.client, newToken)
			if existingToken == nil {
				return put
			}

			// The record of the old token is overwritten, so its removal is kept in the same transaction.
			keep := b.schema.TokenRemoval().ForToken(sink.SinkKey, existingToken.ID()).Put(b.client, *existingToken)
			return op.Txn(b.client).Merge(put, keep)
		}).
		// Delete old token after the new token is saved
		AddProcessor(func(ctx context.Context, r *op.Result[keboolasink.Token]) {
			// Skip if the operation failed, or there is no old token
			if r.Err() != nil || existingToken == nil {
				return
			}

			// Delete old token
			b.removeRecorded(ctx, *existingToken, "old token")
		}),
	)

	b.logger.Info(ctx, "created token")
	return *result, nil
}
