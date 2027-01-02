package records

import (
	"io"
	"net/http"
)

const storageTokenHeader = "X-StorageApi-Token"

// RenewingTransport sends a request once more with a new token of the record, when Storage refuses the minted token
// the request carries. It is for requests signed by a token of the provider only.
type RenewingTransport struct {
	next     http.RoundTripper
	provider *Provider
}

func NewRenewingTransport(next http.RoundTripper, provider *Provider) *RenewingTransport {
	return &RenewingTransport{next: next, provider: provider}
}

func (t *RenewingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.next.RoundTrip(request)
	if err != nil || response.StatusCode != http.StatusUnauthorized {
		return response, err
	}
	// A body which was sent can be sent again only when it can be read again.
	if request.Body != nil && request.Body != http.NoBody && request.GetBody == nil {
		return response, nil
	}

	token, ok := t.provider.Renew(request.Context(), request.Header.Get(storageTokenHeader))
	if !ok {
		return response, nil
	}

	again := request.Clone(request.Context())
	if request.GetBody != nil {
		body, err := request.GetBody()
		if err != nil {
			return response, nil //nolint:nilerr // the refusal is the answer
		}
		again.Body = body
	}
	again.Header.Set(storageTokenHeader, token)

	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	response, err = t.next.RoundTrip(again)
	if err == nil && response.StatusCode == http.StatusUnauthorized {
		// not handed out again: the next operation asks Connection
		t.provider.drop(token)
	}
	return response, err
}
