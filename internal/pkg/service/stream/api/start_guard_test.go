package api

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	streamDeps "github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

func TestStart_FollowUpByServiceRequiresTheServiceToken(t *testing.T) {
	t.Parallel()

	apiScp, mock := streamDeps.NewMockedAPIScopeWithConfig(t, t.Context(), func(cfg *config.Config) {
		cfg.Sink.Table.Keboola.FollowUpByService = true
	})

	require.ErrorContains(t, Start(t.Context(), apiScp, mock.TestConfig()), "requires \"api.kubernetesTokenPath\"")
}
