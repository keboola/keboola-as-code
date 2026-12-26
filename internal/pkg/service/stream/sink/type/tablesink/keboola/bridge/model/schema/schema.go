package schema

import (
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"
)

type Schema struct {
	token        Token
	tokenRemoval TokenRemoval
	file         File
}

func New(s *serde.Serde) Schema {
	return Schema{
		token:        forToken(s),
		tokenRemoval: forTokenRemoval(s),
		file:         forFile(s),
	}
}

func (s Schema) Token() Token {
	return s.token
}

func (s Schema) TokenRemoval() TokenRemoval {
	return s.tokenRemoval
}

func (s Schema) File() File {
	return s.file
}
