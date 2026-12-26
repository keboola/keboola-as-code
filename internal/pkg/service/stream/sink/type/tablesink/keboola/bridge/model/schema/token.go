package schema

import (
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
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
	etcdop.PrefixT[keboolasink.TokenRemoval]
}

func forTokenRemoval(s *serde.Serde) TokenRemoval {
	return TokenRemoval{PrefixT: etcdop.NewTypedPrefix[keboolasink.TokenRemoval]("storage/keboola/secret/token-removal", s)}
}

// ForToken has the token ID in the key, a sink with the same key may leave more tokens behind.
func (v TokenRemoval) ForToken(k key.SinkKey, tokenID string) etcdop.KeyT[keboolasink.TokenRemoval] {
	return v.Key(k.String() + "/" + tokenID)
}
