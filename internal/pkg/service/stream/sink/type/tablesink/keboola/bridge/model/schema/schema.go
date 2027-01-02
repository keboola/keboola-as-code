package schema

import "github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"

type Schema struct {
	token      Token
	file       File
	sinkRecord SinkRecord
}

func New(s *serde.Serde) Schema {
	return Schema{
		token:      forToken(s),
		file:       forFile(s),
		sinkRecord: forSinkRecord(s),
	}
}

func (s Schema) Token() Token {
	return s.token
}

func (s Schema) SinkRecord() SinkRecord {
	return s.sinkRecord
}

func (s Schema) File() File {
	return s.file
}
