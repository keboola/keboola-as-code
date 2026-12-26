package bridge

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/keboola/keboola-as-code/internal/pkg/encoding/json"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

const (
	holderTokenDeletePath = "/manage/internal/auth-bridge/holder-tokens/delete"
	holderTokenRefused    = "manage.authBridge.holderTokenRefused"   //nolint:gosec // G101: an error code
	holderTokenNotProven  = "manage.authBridge.holderTokenNotProven" //nolint:gosec // G101: an error code
	// Enough for the answer of the route, which is a status or a code.
	holderTokenAnswerLimit = 64 * 1024
)

type serviceAuth interface {
	AuthHeaders() (map[string]string, error)
}

// HolderTokenRemover asks Connection to delete a token which the service holds, by its secret string.
type HolderTokenRemover struct {
	url    string
	auth   serviceAuth
	client *http.Client
}

type holderTokenDelete struct {
	ProjectID       int    `json:"projectId"`
	Token           string `json:"token"`
	CauseCredential string `json:"causeCredential,omitempty"`
}

type holderTokenAnswer struct {
	Status string `json:"status"`
	Code   string `json:"code"`
}

func NewHolderTokenRemover(connectionURL string, auth serviceAuth, timeout time.Duration) *HolderTokenRemover {
	return &HolderTokenRemover{
		url:  strings.TrimSuffix(connectionURL, "/") + holderTokenDeletePath,
		auth: auth,
		client: &http.Client{
			Timeout: timeout,
			// The body carries a secret, it goes to the configured Connection only.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// RemoveToken implements TokenRemover. Errors never contain the request or the body of the answer.
func (r *HolderTokenRemover) RemoveToken(ctx context.Context, request TokenRemovalRequest) error {
	body, err := json.Encode(holderTokenDelete{ProjectID: int(request.ProjectID), Token: request.Secret, CauseCredential: request.CauseCredential}, false)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return err
	}

	headers, err := r.auth.AuthHeaders()
	if err != nil {
		return err
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	// A body which cannot be read or parsed leaves the answer empty, which is a failure unless the status says more.
	var answer holderTokenAnswer
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, holderTokenAnswerLimit))
	if readErr == nil {
		_ = json.Decode(raw, &answer)
	}

	switch {
	case resp.StatusCode == http.StatusOK && (answer.Status == "deleted" || answer.Status == "gone"):
		return nil
	case resp.StatusCode == http.StatusNotFound:
		return ErrTokenRemovalRouteMissing
	case resp.StatusCode == http.StatusConflict && answer.Code == holderTokenNotProven,
		resp.StatusCode == http.StatusForbidden && answer.Code == holderTokenRefused:
		return errors.Errorf(`%w: %d %s`, ErrTokenRemovalRefused, resp.StatusCode, answer.Code)
	default:
		return errors.Errorf(`unexpected answer of the token removal: %d %s`, resp.StatusCode, answer.Code)
	}
}
