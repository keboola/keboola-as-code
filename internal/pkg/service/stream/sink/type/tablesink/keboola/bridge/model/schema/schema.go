package schema

import "github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"

type Schema struct {
	token         Token
	file          File
	sinkRecord    SinkRecord
	sinkRecordEnd SinkRecordEnd
	sinkOldToken  SinkOldToken
	orphan        SinkRecordOrphan
}

func New(s *serde.Serde) Schema {
	return Schema{
		token:         forToken(s),
		file:          forFile(s),
		sinkRecord:    forSinkRecord(s),
		sinkRecordEnd: forSinkRecordEnd(s),
		sinkOldToken:  forSinkOldToken(s),
		orphan:        forSinkRecordOrphan(s),
	}
}

func (s Schema) Token() Token {
	return s.token
}

func (s Schema) SinkRecordEnd() SinkRecordEnd {
	return s.sinkRecordEnd
}

func (s Schema) SinkRecord() SinkRecord {
	return s.sinkRecord
}

func (s Schema) File() File {
	return s.file
}

func (s Schema) SinkOldToken() SinkOldToken {
	return s.sinkOldToken
}

func (s Schema) SinkRecordOrphan() SinkRecordOrphan {
	return s.orphan
}
