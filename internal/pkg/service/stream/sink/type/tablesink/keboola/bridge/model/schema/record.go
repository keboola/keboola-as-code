package schema

import (
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/serde"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
)

type (
	// SinkRecord is an etcd prefix that stores which authority record each sink runs on.
	SinkRecord struct {
		etcdop.PrefixT[keboolasink.SinkRecord]
	}
)

func forSinkRecord(s *serde.Serde) SinkRecord {
	return SinkRecord{PrefixT: etcdop.NewTypedPrefix[keboolasink.SinkRecord]("storage/keboola/sink-record", s)}
}

func (v SinkRecord) ForSink(k key.SinkKey) etcdop.KeyT[keboolasink.SinkRecord] {
	return v.Key(k.String())
}
