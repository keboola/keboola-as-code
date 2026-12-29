package bridge

import (
	"context"
	"net/http"
	"slices"
	"sync"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/keboola/keboola-sdk-go/v2/pkg/request"
	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/iterator"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// The Storage API answers with these codes for a token which does not exist.
// The status alone is not enough, also a proxy or a gateway answers 401 and 404.
const (
	errCodeTokenInvalid  = "storage.tokenInvalid"
	errCodeTokenNotFound = "storage.tokens.notFound"
)

// TokenRemovalGroup is the distribution group of the nodes which repeat failed deletions.
const TokenRemovalGroup = "sink.token.removal" // nolint: gosec // a group name, not a credential

type tokenRemovalDistribution interface {
	IsOwner(key string) (bool, error)
}

// removalRecord is a kept record with its etcd key, which gives the order of a pass.
type removalRecord struct {
	key   string
	token keboolasink.Token
}

// deleteTokenByItself deletes the token with its own secret, so it does not depend on the rights of any caller.
// A nil error means that the token does not exist any more.
func (b *Bridge) deleteTokenByItself(ctx context.Context, tokenID, secret string) error {
	if secret == "" {
		return errors.New("the secret of the token is not stored, the token has to be deleted by hand")
	}

	// The request is not DeleteTokenRequest of the SDK, which panics on a DELETE without a response.
	err := request.NewHTTPRequest(b.publicAPI.Client()).
		WithError(&keboola.StorageError{}).
		WithDelete("v2/storage/tokens/{tokenId}").
		AndPathParam("tokenId", tokenID).
		AndHeader("X-StorageAPI-Token", secret).
		SendOrErr(ctx)

	var storageErr *keboola.StorageError
	if errors.As(err, &storageErr) && isTokenGone(storageErr) {
		return nil
	}

	return err
}

func isTokenGone(err *keboola.StorageError) bool {
	switch err.StatusCode() {
	case http.StatusUnauthorized:
		// A secret which is not accepted belongs to no token.
		return err.ErrCode == errCodeTokenInvalid
	case http.StatusNotFound:
		return err.ErrCode == errCodeTokenNotFound
	default:
		return false
	}
}

// removeRecorded deletes a token whose record is kept, and drops the record once the token is gone.
func (b *Bridge) removeRecorded(ctx context.Context, record keboolasink.Token, name string) {
	ctx = ctxattr.ContextWith(ctx, attribute.String("token.ID", record.ID()))

	// A processor runs also after some commits which failed, for example on a lost lock, and is not told so.
	inUse, err := b.tokenInUse(ctx, record.SinkKey, record.ID())
	if err != nil {
		b.logger.Warn(ctx, errors.Errorf(`cannot delete %s: %w`, name, err).Error())
		return
	}
	if inUse {
		b.logger.Info(ctx, name+" is still used by the sink, it is not deleted")
		b.dropTokenRemoval(ctx, record)
		return
	}

	b.logger.Info(ctx, "deleting "+name)
	token, err := record.DecryptToken(ctx, b.tokenEncryptor, cloudencrypt.Metadata{"sink": record.String()})
	if err == nil {
		err = b.deleteTokenByItself(ctx, record.ID(), token.Token)
	}
	if err != nil {
		b.logger.Warn(ctx, errors.Errorf(`cannot delete %s: %w`, name, err).Error())
		return
	}

	b.dropTokenRemoval(ctx, record)
	b.logger.Info(ctx, "deleted "+name)
}

// tokenInUse is true if the token is the one saved for its sink.
func (b *Bridge) tokenInUse(ctx context.Context, sinkKey key.SinkKey, tokenID string) (bool, error) {
	var active *keboolasink.Token
	if err := b.schema.Token().ForSink(sinkKey).GetOrNil(b.client).WithResultTo(&active).Do(ctx).Err(); err != nil {
		return false, err
	}

	return active != nil && active.ID() == tokenID, nil
}

// rollbackToken deletes a token which was created by a failed operation, unless its sink uses it.
// The record is stored before the request, which may use all the time of the rollback.
func (b *Bridge) rollbackToken(ctx context.Context, sinkKey key.SinkKey, token keboola.Token, metadata cloudencrypt.Metadata) error {
	recordCtx, cancel := b.recordContext(ctx)
	defer cancel()

	// A token which cannot be encrypted is not stored, its deletion is tried once.
	record, storeErr := b.storedToken(recordCtx, sinkKey, token, metadata)
	if storeErr == nil {
		storeErr = b.keepTokenRemoval(ctx, record)
	}

	// The commit of the operation may be applied although it reports an error, for example if the answer is lost.
	readCtx, cancelRead := b.recordContext(ctx)
	defer cancelRead()
	inUse, err := b.tokenInUse(readCtx, sinkKey, token.ID)
	if err != nil {
		if storeErr != nil {
			b.logger.Errorf(ctx, `cannot keep the record of token "%s" and cannot find out whether its sink uses it, check it before it is deleted by hand: %s`, token.ID, storeErr)
		}
		return errors.Errorf(`cannot delete token "%s": %w`, token.ID, err)
	}
	if inUse {
		b.logger.Infof(ctx, `token "%s" is used by the sink, it is not deleted`, token.ID)
		if storeErr == nil {
			b.dropTokenRemoval(ctx, record)
		}
		return nil
	}

	if err := b.deleteTokenByItself(ctx, token.ID, token.Token); err != nil {
		// Nothing repeats the deletion of a token without a record.
		if storeErr != nil {
			b.logger.Errorf(ctx, `cannot keep the record of token "%s", it has to be deleted by hand: %s`, token.ID, storeErr)
		}
		return errors.Errorf(`cannot delete token "%s": %w`, token.ID, err)
	}

	if storeErr == nil {
		b.dropTokenRemoval(ctx, record)
	}
	return nil
}

// storedToken returns the form of the token which is saved to the database.
func (b *Bridge) storedToken(ctx context.Context, sinkKey key.SinkKey, token keboola.Token, metadata cloudencrypt.Metadata) (keboolasink.Token, error) {
	stored := keboolasink.Token{SinkKey: sinkKey, TokenID: token.ID}
	if b.tokenEncryptor == nil {
		stored.Token = &token
		return stored, nil
	}

	ciphertext, err := b.tokenEncryptor.Encrypt(ctx, token, metadata)
	if err != nil {
		return keboolasink.Token{}, err
	}

	stored.EncryptedToken = string(ciphertext)
	return stored, nil
}

// recordContext is independent of the operation, a record is written also when its time is up.
func (b *Bridge) recordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(context.WithoutCancel(ctx), b.config.TokenRemovalRecordTimeout, errors.New("token removal record timeout"))
}

func (b *Bridge) keepTokenRemoval(ctx context.Context, record keboolasink.Token) error {
	ctx, cancel := b.recordContext(ctx)
	defer cancel()
	k := b.schema.TokenRemoval().ForToken(record.SinkKey, record.ID())
	return k.Put(b.client, record).Do(ctx).Err()
}

func (b *Bridge) dropTokenRemoval(ctx context.Context, record keboolasink.Token) {
	ctx, cancel := b.recordContext(ctx)
	defer cancel()
	k := b.schema.TokenRemoval().ForToken(record.SinkKey, record.ID())
	if err := k.Delete(b.client).Do(ctx).Err(); err != nil {
		b.logger.Warnf(ctx, `cannot delete the removal record of token "%s": %s`, record.ID(), err)
	}
}

// RetryTokenRemovals repeats the deletion of every token whose record is kept.
// Passes of more nodes may overlap, a token which is already gone counts as deleted.
func (b *Bridge) RetryTokenRemovals(ctx context.Context) error {
	var records []removalRecord
	err := b.schema.TokenRemoval().GetAllRaw(b.client).Do(ctx).ForEach(func(kv *op.KeyValue, _ *iterator.Header) error {
		record, err := b.schema.TokenRemoval().Decode(ctx, kv)
		if err != nil || !isRemovable(record) {
			// The value may hold a secret, only the key is logged.
			b.logger.Errorf(ctx, `cannot read the removal record "%s", it is skipped`, string(kv.Key))
			return nil //nolint:nilerr // the other records are read anyway
		}

		records = append(records, removalRecord{key: string(kv.Key), token: record})
		return nil
	})
	if err != nil {
		return err
	}

	// A pass may end before it reaches every record, so it starts after the last one tried.
	// Otherwise records which get no answer would keep the later ones from being tried.
	if last := b.lastRetried.Load(); last != nil {
		if next := slices.IndexFunc(records, func(r removalRecord) bool { return r.key > *last }); next > 0 {
			records = slices.Concat(records[next:], records[:next])
		}
	}

	for _, record := range records {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		// A copy, the pointer must not keep the whole record with its token.
		last := record.key
		b.lastRetried.Store(&last)
		b.removeRecorded(ctx, record.token, "token")
	}

	return nil
}

// isRemovable is true if the record names its sink and its token, the keys of an incomplete one cannot be built.
func isRemovable(record keboolasink.Token) bool {
	hasSink := record.ProjectID != 0 && record.BranchID != 0 && record.SourceID != "" && record.SinkID != ""
	hasToken := record.Token != nil || record.EncryptedToken != ""
	return hasSink && hasToken && record.ID() != ""
}

// StartTokenRemovalRetry repeats failed deletions periodically until the process is shut down.
// Only the node which owns the work runs a pass.
func (b *Bridge) StartTokenRemovalRetry(distribution tokenRemovalDistribution) {
	// The loop belongs to the process, not to a request.
	ctx, cancel := context.WithCancelCause(context.Background())
	wg := &sync.WaitGroup{}
	b.process.OnShutdown(func(_ context.Context) {
		cancel(errors.New("shutting down: sink token removal"))
		wg.Wait()
	})

	ticker := b.clock.NewTicker(b.config.TokenRemovalRetryInterval)
	wg.Go(func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.Chan():
				if isOwner, err := distribution.IsOwner(TokenRemovalGroup); err != nil {
					b.logger.Warnf(ctx, "cannot repeat the removal of sink tokens: %s", err)
				} else if isOwner {
					b.retryPass(ctx)
				}
			}
		}
	})
}

// retryPass is one pass of the retry loop, it ends before the next one is due.
func (b *Bridge) retryPass(ctx context.Context) {
	passCtx, cancel := context.WithTimeoutCause(ctx, b.config.TokenRemovalRetryInterval, errors.New("sink token removal pass timeout"))
	defer cancel()

	// An error caused by the shutdown is expected.
	if err := b.RetryTokenRemovals(passCtx); err != nil && ctx.Err() == nil {
		b.logger.Warnf(ctx, "cannot repeat the removal of sink tokens: %s", err)
	}
}
