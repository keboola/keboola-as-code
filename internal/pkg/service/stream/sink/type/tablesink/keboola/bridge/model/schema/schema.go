package schema

import (
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
)

type Schema struct {
	token        Token
	tokenRemoval TokenRemoval
	removalPass  etcdop.KeyT[keboolasink.TokenRemovalPass]
	file         File
}

func New(s *serde.Serde) Schema {
	return Schema{
		token:        forToken(s),
		tokenRemoval: forTokenRemoval(s),
		removalPass:  forTokenRemovalPass(s),
		file:         forFile(s),
	}
}

func (s Schema) Token() Token {
	return s.token
}

func (s Schema) TokenRemoval() TokenRemoval {
	return s.tokenRemoval
}

func (s Schema) TokenRemovalPass() etcdop.KeyT[keboolasink.TokenRemovalPass] {
	return s.removalPass
}

func (s Schema) File() File {
	return s.file
}
