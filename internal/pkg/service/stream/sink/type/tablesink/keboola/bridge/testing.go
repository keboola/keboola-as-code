package bridge

import (
	"context"
	"net/http"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/plugin"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/statistics"
)

// UseSinkRecords gives a bridge a fake Connection and switches the move to records on. Only tests call it.
func (b *Bridge) UseSinkRecords(client recordClient, tokens *records.Provider, api *keboola.PublicAPI) {
	b.records = &sinkRecords{client: client, tokens: tokens, api: api}
	b.config.Records.MoveEnabled = true
}

// UseSinkRecordsAt wires the records as the constructor of the bridge does, to a Connection and Storage at the host,
// over plain HTTP. Only tests call it.
func (b *Bridge) UseSinkRecordsAt(d dependencies, host, tokenPath string) error {
	config := b.config.Records
	config.KubernetesTokenPath = tokenPath
	wired, err := newSinkRecords(hostedAt{dependencies: d, host: host}, config, http.DefaultTransport)
	if err != nil {
		return err
	}
	b.records = wired
	b.config.Records.MoveEnabled = true
	return nil
}

type hostedAt struct {
	dependencies
	host string
}

func (d hostedAt) StorageAPIHost() string {
	return d.host
}

// ImportFile imports a file as the import operator does. Only tests call it.
func (b *Bridge) ImportFile(ctx context.Context, file plugin.File) error {
	return b.importFile(ctx, file, statistics.Value{})
}
