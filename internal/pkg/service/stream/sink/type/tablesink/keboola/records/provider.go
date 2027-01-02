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
	tokens map[int]held
	// successors leads from a token which Storage refused to the one minted in its place.
	successors map[string]held
	// final are tokens after which no other is minted on a refusal, so that refusals cannot loop, by their expiry.
	final map[string]time.Time
}

type held struct {
	Token
	projectID int
}

type minter interface {
	Mint(ctx context.Context, projectID, recordID int) (Token, error)
}

// NewProvider keeps a minted token until refreshBefore its expiry, which has to be longer than anything done with it.
func NewProvider(client minter, clock clockwork.Clock, refreshBefore time.Duration) *Provider {
	return &Provider{
		client: client, clock: clock, refreshBefore: refreshBefore, tokens: map[int]held{},
		successors: map[string]held{}, final: map[string]time.Time{},
	}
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
	p.tokens[recordID] = held{Token: token, projectID: projectID}
	return token, nil
}

// Renew returns the token to use instead of a refused one: a new one of the same record, minted once. It answers false
// when there is none: the refused token is not one of the provider, its successor was refused too, or the mint fails.
func (p *Provider) Renew(ctx context.Context, refused string) (string, bool) {
	recordID, projectID, successor, found := p.holder(refused)
	if successor != "" {
		return successor, true
	}
	if !found {
		return "", false
	}

	token, err := p.client.Mint(ctx, projectID, recordID)
	if err != nil {
		return "", false
	}

	p.lock.Lock()
	defer p.lock.Unlock()
	p.prune()
	p.final[token.Token] = token.Expires
	if token.Token == refused {
		// Nothing else to hand out now: the next operation asks Connection again.
		delete(p.tokens, recordID)
		return "", false
	}
	p.tokens[recordID] = held{Token: token, projectID: projectID}
	p.successors[refused] = p.tokens[recordID]
	return token.Token, true
}

// prune forgets what is known about tokens which have expired. The lock is held.
func (p *Provider) prune() {
	now := p.clock.Now()
	for refused, successor := range p.successors {
		if !successor.Expires.After(now) {
			delete(p.successors, refused)
		}
	}
	for token, expires := range p.final {
		if !expires.After(now) {
			delete(p.final, token)
		}
	}
}

// drop stops handing out a token which Storage refused.
func (p *Provider) drop(refused string) {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.dropLocked(refused)
}

func (p *Provider) dropLocked(refused string) {
	for recordID, token := range p.tokens {
		if token.Token.Token == refused {
			delete(p.tokens, recordID)
		}
	}
}

// holder finds the record whose kept token was refused, or the successor it already has.
func (p *Provider) holder(refused string) (recordID, projectID int, successor string, found bool) {
	p.lock.Lock()
	defer p.lock.Unlock()
	if successor, ok := p.successors[refused]; ok {
		return 0, 0, successor.Token.Token, false
	}
	if _, ok := p.final[refused]; ok {
		// It was minted for a refused one and is refused too: it is dropped, so the next operation mints afresh.
		p.dropLocked(refused)
		return 0, 0, "", false
	}
	for recordID, token := range p.tokens {
		if token.Token.Token == refused {
			return recordID, token.projectID, "", true
		}
	}
	return 0, 0, "", false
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
	return token.Token, true
}
