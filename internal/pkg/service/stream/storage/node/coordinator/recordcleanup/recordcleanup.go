// Package recordcleanup revokes the authority records of sinks which no sink runs on and retires their old tokens.
package recordcleanup

import (
	"context"
	"sync"

	"github.com/jonboulle/clockwork"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/distribution"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/servicectx"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	keboolaSinkBridge "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/bridge"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

type dependencies interface {
	Clock() clockwork.Clock
	Logger() log.Logger
	Process() *servicectx.Process
	KeboolaSinkBridge() *keboolaSinkBridge.Bridge
	DistributionNode() *distribution.Node
}

// Start runs the clean-up of the records of sinks, where the records are configured.
func Start(d dependencies, cfg keboolasink.RecordsConfig) error {
	if cfg.KubernetesTokenPath == "" {
		return nil
	}

	// Several coordinator nodes split the projects between them.
	dist, err := d.DistributionNode().Group("storage.sink.records.cleanup")
	if err != nil {
		return err
	}
	owns := func(projectID keboola.ProjectID) (bool, error) {
		return dist.IsOwner(projectID.String())
	}

	logger := d.Logger().WithComponent("storage.sink.records.cleanup")
	bridge := d.KeboolaSinkBridge()

	ctx, cancel := context.WithCancelCause(context.Background())
	wg := &sync.WaitGroup{}
	d.Process().OnShutdown(func(ctx context.Context) {
		logger.Info(ctx, "received shutdown request")
		cancel(errors.New("shutting down: record cleanup"))
		wg.Wait()
		logger.Info(ctx, "shutdown done")
	})

	wg.Go(func() {
		ticker := d.Clock().NewTicker(cfg.CleanupInterval)
		defer ticker.Stop()

		for {
			runCtx, runCancel := context.WithTimeoutCause(ctx, cfg.CleanupInterval, errors.New("record clean up timeout"))
			if err := bridge.CleanSinkRecords(runCtx, owns); err != nil && !errors.Is(err, context.Canceled) {
				logger.Errorf(runCtx, `clean up of the authority records of sinks failed: %s`, err)
			}
			runCancel()

			select {
			case <-ctx.Done():
				return
			case <-ticker.Chan():
			}
		}
	})

	return nil
}
