package sink

import (
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/op"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
)

// CountWithDeleted counts the sinks of a source, the deleted ones too. Both counts are read in one transaction, so a sink
// which is deleted or undeleted meanwhile is in one of them.
func (r *Repository) CountWithDeleted(k key.SourceKey) *op.TxnOp[int64] {
	var total int64
	add := func(count int64) { total += count }
	return op.TxnWithResult(r.client, &total).Then(
		r.schema.Active().InSource(k).Count(r.client).WithOnResult(add),
		r.schema.Deleted().InSource(k).Count(r.client).WithOnResult(add),
	)
}
