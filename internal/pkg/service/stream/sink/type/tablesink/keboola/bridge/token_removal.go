package bridge

import (
	"context"
	"sync"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/servicectx"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

const tokenRemovalLock = "keboola.bridge.tokenRemoval"

// ErrTokenRemovalRouteMissing says that Connection does not offer the removal of a token to a service.
// It is not the answer for a token which does not exist.
var ErrTokenRemovalRouteMissing = errors.New("Connection has no route for a service to remove a token")

// ErrTokenRemovalRefused says that Connection keeps the token and a soon repeat would not change it.
var ErrTokenRemovalRefused = errors.New("Connection refused to remove the token")

// errTokenSecretMissing is the case of a token which could not be encrypted, so only its ID was stored.
var errTokenSecretMissing = errors.New("the secret of the token is not stored, the token has to be deleted by hand")

// TokenRemover removes a token by its secret string, with the identity of the service.
// A nil error means that the token does not exist any more.
type TokenRemover interface {
	RemoveToken(ctx context.Context, request TokenRemovalRequest) error
}

type TokenRemovalRequest struct {
	ProjectID keboola.ProjectID
	Secret    string
	// CauseCredential is the credential of who asked for the operation. It is empty for a repeated attempt,
	// it is never stored.
	CauseCredential string
}

type causeCredentialKey struct{}

// ContextWithCauseCredential keeps the credential of the request, so that Connection can name who caused a removal.
func ContextWithCauseCredential(ctx context.Context, credential string) context.Context {
	return context.WithValue(ctx, causeCredentialKey{}, credential)
}

// UseTokenRemover sets how the service removes a token with its own identity, and starts the repeating of failed
// removals. It has effect only with the follow-up steps done by the service, and it is called before any operation.
func (b *Bridge) UseTokenRemover(remover TokenRemover) {
	if !b.removesByService() {
		return
	}

	b.tokenRemover = remover
	b.startTokenRemovalRetry(b.process)
}

func (b *Bridge) removesByService() bool {
	return b.config.FollowUpByService
}

// removeToken removes the token as the service. Without the route it is removed with the caller's token, if there is one.
func (b *Bridge) removeToken(ctx context.Context, api *keboola.AuthorizedAPI, token keboolasink.Token) error {
	if b.removesByService() && b.tokenRemover != nil {
		decrypted, err := token.DecryptToken(ctx, b.tokenEncryptor, cloudencrypt.Metadata{"sink": token.String()})
		if err != nil {
			return errors.Errorf(`cannot decrypt token: %w`, err)
		}
		if decrypted.Token == "" && api == nil {
			return errTokenSecretMissing
		}

		// Without the secret only the caller's token can remove it, by the ID.
		if decrypted.Token != "" {
			cause, _ := ctx.Value(causeCredentialKey{}).(string)
			err = b.tokenRemover.RemoveToken(ctx, TokenRemovalRequest{ProjectID: token.ProjectID, Secret: decrypted.Token, CauseCredential: cause})
			if !errors.Is(err, ErrTokenRemovalRouteMissing) {
				return err
			}
		}
	}

	if api == nil {
		return ErrTokenRemovalRouteMissing
	}

	return b.deleteTokenAsCaller(ctx, api, token.ID())
}

func (b *Bridge) deleteTokenAsCaller(ctx context.Context, api *keboola.AuthorizedAPI, tokenID string) error {
	err := api.DeleteTokenRequest(tokenID).SendOrErr(ctx)

	// Connection answers 404 also for a master token, which exists, so the code says that the token is gone.
	var storageErr *keboola.StorageError
	if errors.As(err, &storageErr) && storageErr.ErrCode == "storage.tokens.notFound" {
		return nil
	}

	return err
}

// removeRecorded removes a token whose removal is already stored, and drops the record once the token is gone.
func (b *Bridge) removeRecorded(ctx context.Context, api *keboola.AuthorizedAPI, removal keboolasink.TokenRemoval, name string) {
	ctx = ctxattr.ContextWith(
		ctx,
		attribute.String("token.ID", removal.Record.ID()),
		attribute.String("cause.tokenID", removal.RemovedBy.TokenID),
		attribute.String("cause.userID", removal.RemovedBy.UserID),
	)

	b.logger.Info(ctx, "deleting "+name)
	if err := b.removeToken(ctx, api, removal.Record); err != nil {
		b.logger.Warn(ctx, errors.Errorf(`cannot delete %s: %w`, name, err).Error())
		if repeatRarely(err) {
			b.keepTokenRemoval(ctx, b.postponed(removal))
		}
		return
	}

	b.dropTokenRemoval(ctx, removal)
	b.logger.Info(ctx, "deleted "+name)
}

// rollbackToken removes a token which was created by a failed operation.
func (b *Bridge) rollbackToken(ctx context.Context, api *keboola.AuthorizedAPI, sink definition.Sink, token keboola.Token, metadata cloudencrypt.Metadata) error {
	record, encryptErr := b.storedToken(ctx, sink.SinkKey, token, metadata)
	if encryptErr != nil {
		// The secret is not stored in plain text, the record keeps the ID only.
		record = keboolasink.Token{SinkKey: sink.SinkKey, Token: &keboola.Token{ID: token.ID}}
	}

	var err error
	if encryptErr == nil {
		err = b.removeToken(ctx, api, record)
	} else {
		err = b.deleteTokenAsCaller(ctx, api, token.ID)
	}

	if err == nil {
		return nil
	}

	removal := keboolasink.TokenRemoval{Record: record, RemovedBy: sink.Version.By}
	if errors.Is(err, ErrTokenRemovalRefused) {
		removal = b.postponed(removal)
	}
	b.keepTokenRemoval(ctx, removal)
	return errors.Errorf(`cannot delete token: %w`, err)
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

// repeatRarely is true for a failure which a soon repeat would not change.
func repeatRarely(err error) bool {
	return errors.Is(err, ErrTokenRemovalRefused) || errors.Is(err, errTokenSecretMissing)
}

func (b *Bridge) postponed(removal keboolasink.TokenRemoval) keboolasink.TokenRemoval {
	retryAfter := utctime.From(b.clock.Now().Add(b.config.TokenRemovalRefusedRetryInterval))
	removal.RetryAfter = &retryAfter
	return removal
}

func (b *Bridge) keepTokenRemoval(ctx context.Context, removal keboolasink.TokenRemoval) {
	k := b.schema.TokenRemoval().ForToken(removal.Record.SinkKey, removal.Record.ID())
	if err := k.Put(b.client, removal).Do(ctx).Err(); err != nil {
		b.logger.Errorf(ctx, `cannot keep the record of token "%s", it has to be deleted by hand: %s`, removal.Record.ID(), err)
	}
}

func (b *Bridge) dropTokenRemoval(ctx context.Context, removal keboolasink.TokenRemoval) {
	k := b.schema.TokenRemoval().ForToken(removal.Record.SinkKey, removal.Record.ID())
	if err := k.Delete(b.client).Do(ctx).Err(); err != nil {
		b.logger.Warnf(ctx, `cannot delete the removal record of token "%s": %s`, removal.Record.ID(), err)
	}
}

// RetryTokenRemovals repeats the removal of every token whose record is kept.
func (b *Bridge) RetryTokenRemovals(ctx context.Context) (err error) {
	lock := b.locks.NewMutex(tokenRemovalLock)
	if err := lock.Lock(ctx); err != nil {
		return err
	}
	defer func() {
		if unlockErr := lock.Unlock(ctx); unlockErr != nil && err == nil {
			err = unlockErr
		}
	}()

	removals, err := b.schema.TokenRemoval().GetAll(b.client).Do(ctx).All()
	if err != nil {
		return err
	}

	for _, removal := range removals {
		var active *keboolasink.Token
		if err := b.schema.Token().ForSink(removal.Record.SinkKey).GetOrNil(b.client).WithResultTo(&active).Do(ctx).Err(); err != nil {
			return err
		}

		// The sink uses the token, so it must not be removed.
		if active != nil && active.ID() == removal.Record.ID() {
			b.dropTokenRemoval(ctx, removal)
			continue
		}

		if removal.RetryAfter != nil && b.clock.Now().Before(removal.RetryAfter.Time()) {
			continue
		}

		tokenCtx := ctxattr.ContextWith(ctx, attribute.String("token.ID", removal.Record.ID()))
		err := b.removeToken(tokenCtx, nil, removal.Record)
		if errors.Is(err, ErrTokenRemovalRouteMissing) {
			b.logger.Info(tokenCtx, err.Error())
			return nil
		}
		if err != nil {
			b.logger.Warn(tokenCtx, errors.Errorf(`cannot delete token: %w`, err).Error())
			if repeatRarely(err) {
				b.keepTokenRemoval(tokenCtx, b.postponed(removal))
			}
			continue
		}

		b.dropTokenRemoval(tokenCtx, removal)
		b.logger.Info(tokenCtx, "deleted token")
	}

	return nil
}

func (b *Bridge) startTokenRemovalRetry(process *servicectx.Process) {
	ctx, cancel := context.WithCancelCause(context.Background())
	wg := &sync.WaitGroup{}
	process.OnShutdown(func(_ context.Context) {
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
				if err := b.RetryTokenRemovals(ctx); err != nil {
					b.logger.Warnf(ctx, "cannot repeat the removal of sink tokens: %s", err)
				}
			}
		}
	})
}
