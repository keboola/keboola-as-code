package bridge

import (
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
)

// UseSinkRecords gives a bridge a fake Connection and switches the move to records on. Only tests call it.
func (b *Bridge) UseSinkRecords(client recordClient, tokens *records.Provider, api *keboola.PublicAPI) {
	b.records = &sinkRecords{client: client, tokens: tokens, api: api}
	b.config.Records.MoveEnabled = true
}
