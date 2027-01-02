// Package records is the client of Connection's authority records of Stream sinks.
//
// A record is the standing right of one sink to write into one bucket. Stream creates it for a person it proves, and
// mints short-lived Storage tokens of it. The client signs as the Kubernetes ServiceAccount of the pod.
package records

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola/management"

	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

const (
	pathSinks   = "/manage/internal/auth-bridge/stream-sinks"
	pathRecords = "/manage/internal/auth-bridge/authority-records"
	pathMint    = "/manage/internal/auth-bridge/mint-storage-token"
	// maxErrorBody bounds what is read of the body of a refusal.
	maxErrorBody = 64 * 1024

	// reasonSinkBucketGone refuses a mint: the bucket of the record is gone. A restored bucket is another one.
	reasonSinkBucketGone = "sinkBucketGone"
	// reasonTokenNotSinkShape refuses a retire: the token is not the one of the sink, and stays.
	reasonTokenNotSinkShape = "tokenNotSinkShape"
)

// Operation names what is only stopping a sink, which may be asked about a sink whose bucket is gone.
type Operation string

const (
	// OperationUse creates, changes or runs a sink: every bucket has to exist.
	OperationUse     Operation = ""
	OperationDisable Operation = "disable"
	OperationDelete  Operation = "delete"
)

// Client calls Connection. Requests and responses carry secrets, so its HTTP client is its own and is never logged.
type Client struct {
	baseURL string
	auth    management.Auth
	http    *http.Client
}

// Proof proves the person a sink is created or changed for: exactly one of the fields is set.
type Proof struct {
	// Bearer is the programmatic token of the person.
	Bearer string
	// StorageToken is the Storage token of a member with a built-in role.
	StorageToken string
}

// Record is an authority record of a sink.
type Record struct {
	ID        int    `json:"id"`
	ProjectID int    `json:"projectId"`
	SinkRef   string `json:"configurationId"`
	Origin    string `json:"origin"`
	Created   string `json:"created"`
}

// Token is a minted Storage token of a record. It is held in memory only.
type Token struct {
	TokenID string    `json:"tokenId"`
	Token   string    `json:"token"`
	Expires time.Time `json:"expires"`
}

// CreateRequest names the sink a record is created for.
type CreateRequest struct {
	ProjectID int    `json:"projectId"`
	BranchID  int    `json:"branchId"`
	SourceID  string `json:"sourceId"`
	SinkID    string `json:"sinkId"`
	TableID   string `json:"tableId"`
	// HolderKey names the operation: a repeat with the same key answers the record it made.
	HolderKey string `json:"holderKey"`
}

// Error is an answer of Connection other than success.
type Error struct {
	StatusCode int
	// Code is the string code of the refusal, empty when the answer names none.
	Code    string
	Message string
	// Reason is why, when Connection tells it.
	Reason string
}

func (e *Error) Error() string {
	return fmt.Sprintf("connection answered %d %s: %s", e.StatusCode, e.Code, e.Message)
}

// IsRefused reports an answer which a repeat of the same call does not change.
func IsRefused(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 &&
		apiErr.StatusCode != http.StatusTooManyRequests && apiErr.StatusCode != http.StatusRequestTimeout
}

// IsBucketGone reports a mint refused because the bucket of the record is gone, which ends the record for good.
func IsBucketGone(err error) bool {
	return hasReason(err, reasonSinkBucketGone)
}

// IsNotSinkToken reports a token which Connection will never retire as the one of the sink. Any other refusal of a
// retire may pass later, for example once the stack is set up.
func IsNotSinkToken(err error) bool {
	return hasReason(err, reasonTokenNotSinkShape)
}

func hasReason(err error, reason string) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusForbidden && apiErr.Reason == reason
}

// IsLimitReached reports a create refused because the project has as many records of sinks as it may.
func IsLimitReached(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Code == "manage.authorityRecord.limitExceeded"
}

// NewClient returns a client of the Connection at connectionURL which signs with the token in tokenPath.
func NewClient(connectionURL, tokenPath string, timeout time.Duration) (*Client, error) {
	if tokenPath == "" {
		return nil, errors.New("path of the Kubernetes token is not configured")
	}
	if timeout <= 0 {
		return nil, errors.New("timeout of the calls to Connection must be positive")
	}
	return &Client{
		baseURL: strings.TrimRight(connectionURL, "/"),
		auth:    management.NewKeboolaServiceAccountAuth(tokenPath),
		// A redirect would carry the credentials to another address.
		http: &http.Client{
			Timeout:       timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Check asks whether the person may do the operation on a sink of every one of the tables. Nothing is written.
func (c *Client) Check(
	ctx context.Context, projectID, branchID int, tableIDs []string, operation Operation, proof Proof,
) error {
	body := struct {
		ProjectID    int       `json:"projectId"`
		BranchID     int       `json:"branchId"`
		TableIDs     []string  `json:"tableIds"`
		Operation    Operation `json:"operation,omitempty"`
		StorageToken string    `json:"storageToken,omitempty"`
	}{
		ProjectID: projectID, BranchID: branchID, TableIDs: tableIDs, Operation: operation,
		StorageToken: proof.StorageToken,
	}
	return c.call(ctx, http.MethodPost, pathSinks+"/check", proof.Bearer, body, http.StatusNoContent, nil)
}

// Create returns the record of the sink, narrowed to the bucket of its table.
func (c *Client) Create(ctx context.Context, request CreateRequest, proof Proof) (Record, error) {
	body := struct {
		CreateRequest
		StorageToken string `json:"storageToken,omitempty"`
	}{CreateRequest: request, StorageToken: proof.StorageToken}
	var record Record
	err := c.call(ctx, http.MethodPost, pathSinks+"/records", proof.Bearer, body, http.StatusCreated, &record)
	return record, err
}

// Mint returns a token of the record.
func (c *Client) Mint(ctx context.Context, projectID, recordID int) (Token, error) {
	body := struct {
		ProjectID int `json:"projectId"`
		RecordID  int `json:"authorityRecordId"`
	}{ProjectID: projectID, RecordID: recordID}
	var token Token
	if err := c.call(ctx, http.MethodPost, pathMint, "", body, http.StatusOK, &token); err != nil {
		return Token{}, err
	}
	if token.Token == "" || token.TokenID == "" || token.Expires.IsZero() {
		return Token{}, errors.New("connection answered without a token")
	}
	return token, nil
}

// List returns a page of the active records Stream created in the project, with ids above afterID.
func (c *Client) List(ctx context.Context, projectID, afterID, limit int) ([]Record, error) {
	query := url.Values{
		"projectId": {strconv.Itoa(projectID)},
		"afterId":   {strconv.Itoa(afterID)},
		"limit":     {strconv.Itoa(limit)},
	}
	var records []Record
	err := c.call(ctx, http.MethodGet, pathRecords+"?"+query.Encode(), "", nil, http.StatusOK, &records)
	return records, err
}

// ListAll returns a page of the active sink records of every project, with ids above afterID. The records of a project
// none of whose sinks Stream kept are found this way only.
func (c *Client) ListAll(ctx context.Context, afterID, limit int) ([]Record, error) {
	query := url.Values{"allProjects": {"1"}, "afterId": {strconv.Itoa(afterID)}, "limit": {strconv.Itoa(limit)}}
	var records []Record
	err := c.call(ctx, http.MethodGet, pathRecords+"?"+query.Encode(), "", nil, http.StatusOK, &records)
	return records, err
}

// Revoke ends the record and deletes its tokens.
func (c *Client) Revoke(ctx context.Context, recordID int) error {
	return c.call(ctx, http.MethodDelete, pathRecords+"/"+strconv.Itoa(recordID), "", nil, http.StatusOK, nil)
}

// RetireOldToken deletes the stored token of a sink which runs on a record. A token which is gone is a success.
func (c *Client) RetireOldToken(ctx context.Context, projectID int, sourceID, sinkID, oldToken string) error {
	body := struct {
		ProjectID int    `json:"projectId"`
		SourceID  string `json:"sourceId"`
		SinkID    string `json:"sinkId"`
		OldToken  string `json:"oldStorageToken"`
	}{ProjectID: projectID, SourceID: sourceID, SinkID: sinkID, OldToken: oldToken}
	return c.call(ctx, http.MethodPost, pathSinks+"/old-token/retire", "", body, http.StatusNoContent, nil)
}

func (c *Client) call(ctx context.Context, method, path, bearer string, body any, success int, result any) error {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	headers, err := c.auth.AuthHeaders()
	if err != nil {
		return err
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		request.Header.Set(management.HeaderSubjectToken, "Bearer "+management.BearerValue(bearer))
	}

	response, err := c.http.Do(request)
	if err != nil {
		return errors.Errorf("cannot call Connection: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode != success {
		apiErr := &Error{StatusCode: response.StatusCode}
		var answer struct {
			Code   string          `json:"code"`
			Error  string          `json:"error"`
			Params json.RawMessage `json:"params"`
		}
		if json.NewDecoder(io.LimitReader(response.Body, maxErrorBody)).Decode(&answer) == nil {
			apiErr.Code, apiErr.Message = answer.Code, answer.Error
			// An answer without parameters has an empty list there instead of an object.
			var params struct {
				Reason string `json:"reason"`
			}
			if json.Unmarshal(answer.Params, &params) == nil {
				apiErr.Reason = params.Reason
			}
		}
		return apiErr
	}
	if result == nil {
		return nil
	}
	if err := json.NewDecoder(response.Body).Decode(result); err != nil {
		// The body is not quoted: it may carry a token.
		return errors.New("cannot decode the answer of Connection")
	}
	return nil
}
