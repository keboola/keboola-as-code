package records_test

import (
	"context"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
)

type countingMinter struct {
	clock clockwork.Clock
	calls int
}

func (m *countingMinter) Mint(context.Context, int, int) (records.Token, error) {
	m.calls++
	return records.Token{TokenID: "1", Token: "secret", Expires: m.clock.Now().Add(6 * time.Hour)}, nil
}

// A token close to its expiry is not handed out: a load started with it must outlast it.
func TestProvider_MintsAgainCloseToExpiry(t *testing.T) {
	t.Parallel()

	clock := clockwork.NewFakeClock()
	minter := &countingMinter{clock: clock}
	provider := records.NewProvider(minter, clock, time.Hour)
	mint := func() {
		_, err := provider.Token(t.Context(), 1, 7)
		require.NoError(t, err)
	}

	mint()
	clock.Advance(5*time.Hour - time.Second)
	mint()
	assert.Equal(t, 1, minter.calls)

	clock.Advance(time.Second)
	mint()
	assert.Equal(t, 2, minter.calls)
}
