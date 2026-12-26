package keboola

import (
	"context"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/utctime"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// Token is a Storage API Token used to create staging files and import files to the target table.
// The token is scoped only to the target table, so there is a separate token for each definition.TableSink.
type Token struct {
	key.SinkKey
	Token          *keboola.Token `json:"token"`
	TokenID        string         `json:"tokenId"`
	EncryptedToken string         `json:"encryptedToken"`
}

// TokenRemoval is the record of a token which its sink does not use any more and which may still exist.
// It is kept until the token is gone.
type TokenRemoval struct {
	Record Token `json:"record"`
	// RemovedBy is who asked for the operation which left the token unused.
	RemovedBy definition.By `json:"removedBy"`
	// RetryAfter postpones the next attempt after a refusal which a soon repeat would not change.
	RetryAfter *utctime.UTCTime `json:"retryAfter,omitempty"`
}

// TokenRemovalPass is the last pass over the kept removals, any node may have done it.
type TokenRemovalPass struct {
	StartedAt utctime.UTCTime `json:"startedAt"`
}

func (token Token) ID() string {
	if token.EncryptedToken != "" {
		return token.TokenID
	}
	return token.Token.ID
}

func (token Token) DecryptToken(ctx context.Context, encryptor *cloudencrypt.GenericEncryptor[keboola.Token], metadata cloudencrypt.Metadata) (keboola.Token, error) {
	if token.EncryptedToken != "" {
		if encryptor == nil {
			return keboola.Token{}, errors.New("missing token encryptor")
		}

		return encryptor.Decrypt(ctx, []byte(token.EncryptedToken), metadata)
	}

	return *token.Token, nil
}
