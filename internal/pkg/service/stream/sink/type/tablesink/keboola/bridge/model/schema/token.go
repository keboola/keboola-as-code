package schema

import (
	"context"

	etcd "go.etcd.io/etcd/client/v3"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/iterator"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
)

type (
	// Token is an etcd prefix that stores all Keboola Storage API token entities.
	Token struct {
		etcdop.PrefixT[keboolasink.Token]
	}
)

func forToken(s *serde.Serde) Token {
	return Token{PrefixT: etcdop.NewTypedPrefix[keboolasink.Token]("storage/keboola/secret/token", s)}
}

func (v Token) ForSink(k key.SinkKey) etcdop.KeyT[keboolasink.Token] {
	return v.Key(k.String())
}

// TokenRemoval is an etcd prefix that stores the tokens which have to be removed.
type TokenRemoval struct {
	etcdop.PrefixT[keboolasink.Token]
	serde *serde.Serde
}

func forTokenRemoval(s *serde.Serde) TokenRemoval {
	return TokenRemoval{PrefixT: etcdop.NewTypedPrefix[keboolasink.Token]("storage/keboola/secret/token-removal", s), serde: s}
}

// GetAllRaw returns the stored values, so that one which cannot be read does not hide the others.
func (v TokenRemoval) GetAllRaw(client etcd.KV) iterator.Definition {
	return etcdop.NewPrefix(v.Prefix()).GetAll(client)
}

func (v TokenRemoval) Decode(ctx context.Context, kv *op.KeyValue) (token keboolasink.Token, err error) {
	err = v.serde.Decode(ctx, kv, &token)
	return token, err
}

// ForToken has the token ID in the key, a sink with the same key may leave more tokens behind.
func (v TokenRemoval) ForToken(k key.SinkKey, tokenID string) etcdop.KeyT[keboolasink.Token] {
	return v.Key(k.String() + "/" + tokenID)
}
