package bridge

import (
	"context"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
)

// RollbackToken runs the rollback of a new token with the given context, rollback.Container never passes an ended one.
func (b *Bridge) RollbackToken(ctx context.Context, sinkKey key.SinkKey, token keboola.Token) error {
	return b.rollbackToken(ctx, sinkKey, token, cloudencrypt.Metadata{"sink": sinkKey.String()})
}
