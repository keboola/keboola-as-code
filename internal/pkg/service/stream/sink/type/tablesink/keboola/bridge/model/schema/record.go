package schema

import (
	"strconv"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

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
	// SinkRecordEnd is an etcd prefix of the records which no sink runs on any more and which are not revoked yet.
	SinkRecordEnd struct {
		etcdop.PrefixT[keboolasink.SinkRecord]
	}
	// SinkRecordOrphan is an etcd prefix of the records which no sink names, by project.
	SinkRecordOrphan struct {
		etcdop.PrefixT[keboolasink.OrphanRecord]
	}
	// SinkOldToken is an etcd prefix of the stored tokens which are to be deleted by Connection.
	SinkOldToken struct {
		etcdop.PrefixT[keboolasink.OldToken]
	}
)

func forSinkRecord(s *serde.Serde) SinkRecord {
	return SinkRecord{PrefixT: etcdop.NewTypedPrefix[keboolasink.SinkRecord]("storage/keboola/sink-record", s)}
}

func (v SinkRecord) ForSink(k key.SinkKey) etcdop.KeyT[keboolasink.SinkRecord] {
	return v.Key(k.String())
}

func (v SinkRecord) InSource(k key.SourceKey) etcdop.PrefixT[keboolasink.SinkRecord] {
	return v.Add(k.String())
}

func forSinkRecordEnd(s *serde.Serde) SinkRecordEnd {
	return SinkRecordEnd{PrefixT: etcdop.NewTypedPrefix[keboolasink.SinkRecord]("storage/keboola/sink-record-end", s)}
}

func (v SinkRecordEnd) ForRecord(k key.SinkKey, recordID int) etcdop.KeyT[keboolasink.SinkRecord] {
	return v.Add(k.String()).Key(strconv.Itoa(recordID))
}

func forSinkRecordOrphan(s *serde.Serde) SinkRecordOrphan {
	return SinkRecordOrphan{PrefixT: etcdop.NewTypedPrefix[keboolasink.OrphanRecord]("storage/keboola/sink-record-orphan", s)}
}

func (v SinkRecordOrphan) ForRecord(projectID keboola.ProjectID, recordID int) etcdop.KeyT[keboolasink.OrphanRecord] {
	return v.Add(projectID.String()).Key(strconv.Itoa(recordID))
}

func forSinkOldToken(s *serde.Serde) SinkOldToken {
	return SinkOldToken{PrefixT: etcdop.NewTypedPrefix[keboolasink.OldToken]("storage/keboola/sink-old-token", s)}
}

func (v SinkOldToken) ForToken(k key.SinkKey, tokenID string) etcdop.KeyT[keboolasink.OldToken] {
	return v.Add(k.String()).Key(tokenID)
}
