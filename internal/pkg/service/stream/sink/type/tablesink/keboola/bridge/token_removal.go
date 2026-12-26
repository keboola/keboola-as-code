package bridge

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/iterator"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/servicectx"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

//nolint:gosec // G101: the name of a lock, not a credential
const tokenRemovalLock = "keboola.bridge.tokenRemoval"

// ErrTokenRemovalRouteMissing says that Connection does not offer the removal of a token to a service.
// It is not the answer for a token which does not exist.
var ErrTokenRemovalRouteMissing = errors.New("Connection has no route for a service to remove a token")

// ErrTokenRemovalRefused says that Connection keeps the token and a soon repeat would not change it.
var ErrTokenRemovalRefused = errors.New("Connection refused to remove the token")

// errTokenSecretMissing is the case of a token which could not be encrypted, so only its ID was stored.
var errTokenSecretMissing = errors.New("the secret of the token is not stored, the token has to be deleted by hand")

// errTokenDecryption is the case of a stored secret which cannot be read back.
var errTokenDecryption = errors.New("cannot decrypt token")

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

// firstAttempts is the time one operation gives to the removals it starts, all its sinks share it.
type firstAttempts struct {
	limit    time.Duration
	deadline time.Time
	// routeMissing says that the caller's token is used, then no removal is left to the repeating.
	routeMissing bool
}

type firstAttemptsStoreKey struct{}

func (firstAttemptsStoreKey) String() string { return "keboola.bridge.firstAttempts" }

func (b *Bridge) firstAttemptsOf(ctx context.Context) *firstAttempts {
	store := op.AtomicOpCtxFrom(ctx)
	if v, ok := store.Value(firstAttemptsStoreKey{}).(*firstAttempts); ok {
		return v
	}

	v := &firstAttempts{limit: b.config.TokenRemovalFirstAttemptsTimeout}
	store.SetValue(firstAttemptsStoreKey{}, v)
	return v
}

// context starts the time with the first removal. It is real time, as the deadline of a context is.
func (v *firstAttempts) context(ctx context.Context) (context.Context, context.CancelFunc) {
	if v.deadline.IsZero() {
		v.deadline = time.Now().Add(v.limit)
	}
	return context.WithDeadlineCause(ctx, v.deadline, errors.New("time for the first removals is up"))
}

// removeToken removes the token as the service. Without the route it is removed with the caller's token, if there is one.
func (b *Bridge) removeToken(ctx context.Context, api *keboola.AuthorizedAPI, token keboolasink.Token) error {
	_, err := b.removeTokenWith(ctx, ctx, api, token)
	return err
}

// removeTokenWith limits only the call of the service by serviceCtx.
func (b *Bridge) removeTokenWith(ctx, serviceCtx context.Context, api *keboola.AuthorizedAPI, token keboolasink.Token) (routeMissing bool, err error) {
	if b.removesByService() && b.tokenRemover != nil {
		err := b.removeAsService(ctx, serviceCtx, token)
		// Without the secret, or without the route, only the caller's token can remove it, by the ID.
		switch {
		case api != nil && errors.Is(err, errTokenSecretMissing):
		case api != nil && errors.Is(err, ErrTokenRemovalRouteMissing):
			routeMissing = true
		default:
			return false, err
		}
	}

	if api == nil {
		return false, ErrTokenRemovalRouteMissing
	}

	return routeMissing, b.deleteTokenAsCaller(ctx, api, token.ID())
}

// removeAsService sends the stored secret of the token to the remover, the cause is taken from ctx.
func (b *Bridge) removeAsService(ctx, serviceCtx context.Context, token keboolasink.Token) error {
	decrypted, err := token.DecryptToken(serviceCtx, b.tokenEncryptor, cloudencrypt.Metadata{"sink": token.String()})
	if err != nil {
		// The end of the context says nothing about the stored secret.
		if serviceCtx.Err() != nil {
			return err
		}
		return errors.Errorf(`%w: %w`, errTokenDecryption, err)
	}
	if decrypted.Token == "" {
		return errTokenSecretMissing
	}

	cause, _ := ctx.Value(causeCredentialKey{}).(string)
	return b.tokenRemover.RemoveToken(serviceCtx, TokenRemovalRequest{ProjectID: token.ProjectID, Secret: decrypted.Token, CauseCredential: cause})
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
func (b *Bridge) removeRecorded(ctx context.Context, api *keboola.AuthorizedAPI, removal keboolasink.TokenRemoval, name string, attempts *firstAttempts) {
	ctx = ctxattr.ContextWith(
		ctx,
		attribute.String("token.ID", removal.Record.ID()),
		attribute.String("cause.tokenID", removal.RemovedBy.TokenID),
		attribute.String("cause.userID", removal.RemovedBy.UserID),
	)

	serviceCtx, checkCtx := ctx, ctx
	if b.removesByService() {
		var cancel context.CancelFunc
		serviceCtx, cancel = attempts.context(ctx)
		defer cancel()
		switch {
		case attempts.routeMissing:
			// The caller removes the token, the limit of the service does not apply.
		case serviceCtx.Err() == nil:
			checkCtx = serviceCtx
		default:
			b.logger.Info(ctx, name+" is left to the repeating, the time for the first attempts is up")
			return
		}
	}

	// A processor runs also after some commits which failed, for example on a lost lock, and is not told so.
	inUse, err := b.tokenInUse(checkCtx, removal.Record)
	if err != nil {
		b.logger.Warn(ctx, errors.Errorf(`cannot delete %s: %w`, name, err).Error())
		return
	}
	if inUse {
		b.logger.Info(ctx, name+" is still used by the sink, it is not deleted")
		b.dropTokenRemoval(ctx, removal)
		return
	}

	b.logger.Info(ctx, "deleting "+name)
	if attempts.routeMissing && api != nil {
		// The service is not asked again, its time may be up.
		err = b.deleteTokenAsCaller(ctx, api, removal.Record.ID())
	} else {
		attempts.routeMissing, err = b.removeTokenWith(ctx, serviceCtx, api, removal.Record)
	}
	if err != nil {
		b.logger.Warn(ctx, errors.Errorf(`cannot delete %s: %w`, name, err).Error())
		if repeatRarely(err) {
			b.keepTokenRemoval(ctx, b.postponed(removal))
		}
		return
	}

	b.dropTokenRemoval(ctx, removal)
	b.logger.Info(ctx, "deleted "+name)
}

// tokenInUse is true if the token is the one saved for its sink. It ends with ctx, unlike a write of a record.
func (b *Bridge) tokenInUse(ctx context.Context, token keboolasink.Token) (bool, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, b.config.TokenRemovalRecordTimeout, errors.New("check of the token in use timeout"))
	defer cancel()

	var active *keboolasink.Token
	if err := b.schema.Token().ForSink(token.SinkKey).GetOrNil(b.client).WithResultTo(&active).Do(ctx).Err(); err != nil {
		return false, err
	}

	return active != nil && active.ID() == token.ID(), nil
}

// rollbackToken removes a token which was created by a failed operation.
// The record is stored before the request, which may use all the time of the rollback.
func (b *Bridge) rollbackToken(ctx context.Context, api *keboola.AuthorizedAPI, sink definition.Sink, token keboola.Token, metadata cloudencrypt.Metadata) error {
	recordCtx, cancel := b.recordContext(ctx)
	defer cancel()

	record, encryptErr := b.storedToken(recordCtx, sink.SinkKey, token, metadata)
	if encryptErr != nil {
		// The secret is not stored in plain text, the record keeps the ID only.
		record = keboolasink.Token{SinkKey: sink.SinkKey, Token: &keboola.Token{ID: token.ID}}
	}

	removal := keboolasink.TokenRemoval{Record: record, RemovedBy: sink.Version.By}
	b.keepTokenRemoval(ctx, removal)

	var err error
	if encryptErr == nil {
		err = b.removeToken(ctx, api, record)
	} else {
		err = b.deleteTokenAsCaller(ctx, api, token.ID)
	}

	if err == nil {
		b.dropTokenRemoval(ctx, removal)
		return nil
	}

	if repeatRarely(err) {
		b.keepTokenRemoval(ctx, b.postponed(removal))
	}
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
	return errors.Is(err, ErrTokenRemovalRefused) || errors.Is(err, errTokenSecretMissing) || errors.Is(err, errTokenDecryption)
}

func (b *Bridge) postponed(removal keboolasink.TokenRemoval) keboolasink.TokenRemoval {
	retryAfter := utctime.From(b.clock.Now().Add(b.config.TokenRemovalRefusedRetryInterval))
	removal.RetryAfter = &retryAfter
	return removal
}

// recordContext is independent of the operation, a record is written also when its time is up.
func (b *Bridge) recordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(context.WithoutCancel(ctx), b.config.TokenRemovalRecordTimeout, errors.New("token removal record timeout"))
}

func (b *Bridge) keepTokenRemoval(ctx context.Context, removal keboolasink.TokenRemoval) {
	ctx, cancel := b.recordContext(ctx)
	defer cancel()
	k := b.schema.TokenRemoval().ForToken(removal.Record.SinkKey, removal.Record.ID())
	if err := k.Put(b.client, removal).Do(ctx).Err(); err != nil {
		b.logger.Errorf(ctx, `cannot keep the record of token "%s", it has to be deleted by hand: %s`, removal.Record.ID(), err)
	}
}

func (b *Bridge) dropTokenRemoval(ctx context.Context, removal keboolasink.TokenRemoval) {
	ctx, cancel := b.recordContext(ctx)
	defer cancel()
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

	// Every node runs the loop, one pass in an interval is enough.
	var last *keboolasink.TokenRemovalPass
	if err := b.schema.TokenRemovalPass().GetOrNil(b.client).WithResultTo(&last).Do(ctx).Err(); err != nil {
		return err
	}
	now := b.clock.Now()
	if last != nil && now.Sub(last.StartedAt.Time()) < b.config.TokenRemovalRetryInterval/2 {
		return nil
	}
	if err := b.schema.TokenRemovalPass().Put(b.client, keboolasink.TokenRemovalPass{StartedAt: utctime.From(now)}).Do(ctx).Err(); err != nil {
		return err
	}

	removals, err := b.tokenRemovals(ctx)
	if err != nil {
		return err
	}

	// The order is random, so that records which fail do not keep the others waiting.
	//nolint:gosec // G404: a weak random number generator is enough for the order
	rand.Shuffle(len(removals), func(i, j int) { removals[i], removals[j] = removals[j], removals[i] })

	failures := 0
	for _, removal := range removals {
		tokenCtx := ctxattr.ContextWith(ctx, attribute.String("token.ID", removal.Record.ID()))
		attempted, err := b.retryTokenRemoval(tokenCtx, removal)
		switch {
		case err == nil:
			// A record which was not sent says nothing about Connection.
			if attempted {
				failures = 0
			}
		case errors.Is(err, ErrTokenRemovalRouteMissing):
			b.logger.Info(tokenCtx, err.Error())
			return nil
		case repeatRarely(err):
			b.logger.Warn(tokenCtx, errors.Errorf(`cannot delete token: %w`, err).Error())
			b.keepTokenRemoval(tokenCtx, b.postponed(removal))
		default:
			b.logger.Warn(tokenCtx, errors.Errorf(`cannot delete token: %w`, err).Error())
			failures++
			if failures >= b.config.TokenRemovalRetryMaxFailures {
				b.logger.Warn(ctx, "the removal of sink tokens keeps failing, the rest waits for the next pass")
				return nil
			}
		}
	}

	return nil
}

// tokenRemovals returns all kept records, a value which cannot be read is skipped.
func (b *Bridge) tokenRemovals(ctx context.Context) (out []keboolasink.TokenRemoval, err error) {
	err = b.schema.TokenRemoval().GetAllRaw(b.client).Do(ctx).ForEach(func(kv *op.KeyValue, _ *iterator.Header) error {
		removal, err := b.schema.TokenRemoval().Decode(ctx, kv)
		if err != nil || (removal.Record.Token == nil && removal.Record.EncryptedToken == "") {
			// The value may hold a secret, only the key is logged.
			b.logger.Errorf(ctx, `cannot read the removal record "%s", it is skipped`, string(kv.Key))
			return nil //nolint:nilerr // the other records are read anyway
		}

		out = append(out, removal)
		return nil
	})
	return out, err
}

func (b *Bridge) retryTokenRemoval(ctx context.Context, removal keboolasink.TokenRemoval) (attempted bool, err error) {
	inUse, err := b.tokenInUse(ctx, removal.Record)
	if err != nil {
		return false, err
	}

	// The sink uses the token, so it must not be removed.
	if inUse {
		b.dropTokenRemoval(ctx, removal)
		return false, nil
	}

	if removal.RetryAfter != nil && b.clock.Now().Before(removal.RetryAfter.Time()) {
		return false, nil
	}

	if err := b.removeToken(ctx, nil, removal.Record); err != nil {
		return true, err
	}

	b.dropTokenRemoval(ctx, removal)
	b.logger.Info(ctx, "deleted token")
	return true, nil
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
