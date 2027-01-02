package records

import (
	"context"
	"sync"
	"time"

	"github.com/jonboulle/clockwork"
)

// Provider hands out the token of a record. A token is kept in memory only, until it comes close to its expiry.
type Provider struct {
	client        minter
	clock         clockwork.Clock
	refreshBefore time.Duration

	lock   sync.Mutex
	tokens map[int]Token
}

type minter interface {
	Mint(ctx context.Context, projectID, recordID int) (Token, error)
}

// NewProvider keeps a minted token until refreshBefore its expiry, which has to be longer than anything done with it.
func NewProvider(client minter, clock clockwork.Clock, refreshBefore time.Duration) *Provider {
	return &Provider{client: client, clock: clock, refreshBefore: refreshBefore, tokens: map[int]Token{}}
}

// Token returns a token of the record. A refusal of Connection is returned as it is, see IsRefused.
func (p *Provider) Token(ctx context.Context, projectID, recordID int) (Token, error) {
	if token, ok := p.kept(recordID); ok {
		return token, nil
	}

	// Concurrent calls may mint twice, Connection answers both with the same live token.
	token, err := p.client.Mint(ctx, projectID, recordID)
	if err != nil {
		return Token{}, err
	}

	p.lock.Lock()
	defer p.lock.Unlock()
	p.tokens[recordID] = token
	return token, nil
}

// Forget drops the token of the record: it is revoked, or Storage refused it and it is to be minted again.
func (p *Provider) Forget(recordID int) {
	p.lock.Lock()
	defer p.lock.Unlock()
	delete(p.tokens, recordID)
}

func (p *Provider) kept(recordID int) (Token, bool) {
	p.lock.Lock()
	defer p.lock.Unlock()
	token, ok := p.tokens[recordID]
	if !ok || token.Expires.Sub(p.clock.Now()) <= p.refreshBefore {
		delete(p.tokens, recordID)
		return Token{}, false
	}
	return token, true
}
