package bridge_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/level/local/volume/assignment"
)

type volumeAssigner interface {
	AssignVolumes(cfg assignment.Config, fileOpenedAt time.Time) assignment.Assignment
}

// waitForVolumes waits until the repository mirrors the registered volumes, a file can be opened only then.
func waitForVolumes(t *testing.T, volumes volumeAssigner, now time.Time) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NotEmpty(c, volumes.AssignVolumes(assignment.NewConfig(), now).Volumes)
	}, 10*time.Second, 10*time.Millisecond)
}
