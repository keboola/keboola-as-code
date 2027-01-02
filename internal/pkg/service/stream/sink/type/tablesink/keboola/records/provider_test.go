package records_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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

type numberedMinter struct{ calls int }

func (m *numberedMinter) Mint(context.Context, int, int) (records.Token, error) {
	m.calls++
	return records.Token{TokenID: "1", Token: fmt.Sprintf("secret-%d", m.calls), Expires: time.Now().Add(6 * time.Hour)}, nil
}

// A refused token is minted again once and the request is sent with the new one, body included. A second refusal is
// the answer.
func TestRenewingTransport_MintsOnceAfterARefusedToken(t *testing.T) {
	t.Parallel()

	accepted := "secret-2"
	var seen []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		seen = append(seen, r.Header.Get("X-StorageApi-Token")+" "+string(body))
		if r.Header.Get("X-StorageApi-Token") != accepted {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	t.Cleanup(server.Close)

	minter := &numberedMinter{}
	provider := records.NewProvider(minter, clockwork.NewRealClock(), time.Hour)
	first, err := provider.Token(t.Context(), 1, 7)
	require.NoError(t, err)
	client := &http.Client{Transport: records.NewRenewingTransport(http.DefaultTransport, provider)}
	send := func() int {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader("load"))
		require.NoError(t, err)
		request.Header.Set("X-StorageApi-Token", first.Token)
		response, err := client.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		return response.StatusCode
	}

	assert.Equal(t, http.StatusOK, send())
	// the caller still holds the refused token: it is sent with the successor, without another mint
	assert.Equal(t, http.StatusOK, send())
	assert.Equal(t, 2, minter.calls)

	accepted = "none"
	seen = nil
	assert.Equal(t, http.StatusUnauthorized, send())
	assert.Equal(t, []string{"secret-1 load", "secret-2 load"}, seen)
	assert.Equal(t, 2, minter.calls)

	// the refused successor is not kept: the next operation asks Connection again
	next, err := provider.Token(t.Context(), 1, 7)
	require.NoError(t, err)
	assert.Equal(t, "secret-3", next.Token)
}
