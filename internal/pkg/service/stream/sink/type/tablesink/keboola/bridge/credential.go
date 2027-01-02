package bridge

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/keboola/go-cloud-encrypt/pkg/cloudencrypt"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	serviceError "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpclient"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	keboolasink "github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// sinkRecords is what a sink with an authority record runs with.
type sinkRecords struct {
	client recordClient
	tokens *records.Provider
	// api carries a minted token, so its HTTP client never dumps what it sends.
	api *keboola.PublicAPI
}

// recordClient is what the lifecycle of records asks of Connection.
type recordClient interface {
	Check(ctx context.Context, projectID, branchID int, tableIDs []string, operation records.Operation, proof records.Proof) error
	Create(ctx context.Context, request records.CreateRequest, proof records.Proof) (records.Record, error)
	Revoke(ctx context.Context, recordID int) error
	RetireOldToken(ctx context.Context, projectID int, sourceID, sinkID, oldToken string) error
	ListAll(ctx context.Context, afterID, limit int) ([]records.Record, error)
}

// transport carries the calls made with minted tokens, its requests are not dumped.
func newSinkRecords(d dependencies, config keboolasink.RecordsConfig, transport http.RoundTripper) (*sinkRecords, error) {
	host := d.StorageAPIHost()
	if !strings.Contains(host, "://") {
		host = "https://" + host
	}
	client, err := records.NewClient(host, config.KubernetesTokenPath, config.Timeout)
	if err != nil {
		return nil, err
	}

	// No debug and no dump output, whatever the configuration says.
	tokens := records.NewProvider(client, d.Clock(), config.RefreshBefore)
	httpClient := httpclient.New(httpclient.WithTelemetry(d.Telemetry())).
		WithTransport(records.NewRenewingTransport(transport, tokens))
	ctx, cancel := context.WithTimeout(context.Background(), config.Timeout)
	defer cancel()
	index, err := keboola.APIIndex(ctx, d.StorageAPIHost(), keboola.WithClient(&httpClient))
	if err != nil {
		return nil, errors.Errorf("cannot load the Storage API index: %w", err)
	}

	return &sinkRecords{
		client: client,
		tokens: tokens,
		api:    keboola.NewPublicAPIFromIndex(d.StorageAPIHost(), index, keboola.WithClient(&httpClient)),
	}, nil
}

// sinkRecord returns the record the sink runs on, nil for a sink with a stored token.
func (b *Bridge) sinkRecord(ctx context.Context, sinkKey key.SinkKey) (*keboolasink.SinkRecord, error) {
	var record *keboolasink.SinkRecord
	err := b.schema.SinkRecord().ForSink(sinkKey).GetOrNil(b.client).WithResultTo(&record).Do(ctx).Err()
	return record, err
}

// recordToken mints the token of the record of a sink.
func (b *Bridge) recordToken(ctx context.Context, record keboolasink.SinkRecord) (keboola.Token, error) {
	if b.records == nil {
		return keboola.Token{}, errors.Errorf(`sink "%s" runs on an authority record, which is not configured`, record.SinkKey)
	}
	if record.Ended {
		return keboola.Token{}, serviceError.NewBadRequestError(
			errors.Errorf(`sink "%s" is stopped, enable it again`, record.SinkKey),
		)
	}
	minted, err := b.records.tokens.Token(ctx, int(record.ProjectID), record.RecordID)
	if records.IsBucketGone(err) {
		return keboola.Token{}, serviceError.NewBadRequestError(errors.Errorf(
			`the bucket "%s" of sink "%s" has been deleted, and a restored bucket is a new one for the sink: disable the sink and enable it again`,
			record.BucketID, record.SinkKey,
		))
	}
	if err != nil {
		return keboola.Token{}, errors.Errorf(`cannot get a token of the authority record of sink "%s": %w`, record.SinkKey, err)
	}
	return keboola.Token{ID: minted.TokenID, Token: minted.Token}, nil
}

// sinkAPI is the Storage API of a sink, signed with its record or with its stored token.
func (b *Bridge) sinkAPI(ctx context.Context, sinkKey key.SinkKey) (*keboola.AuthorizedAPI, error) {
	record, err := b.sinkRecord(ctx, sinkKey)
	if err != nil {
		return nil, err
	}
	if record != nil {
		token, err := b.recordToken(ctx, *record)
		if err != nil {
			return nil, err
		}
		return b.records.api.NewAuthorizedAPI(token.Token, 1*time.Minute), nil
	}

	var stored *keboolasink.Token
	if err := b.schema.Token().ForSink(sinkKey).GetOrNil(b.client).WithResultTo(&stored).Do(ctx).Err(); err != nil {
		return nil, err
	}
	if stored == nil {
		return nil, serviceError.NewResourceNotFoundError("sink token", sinkKey.String(), "database")
	}
	token, err := b.storedTokenValue(ctx, *stored)
	if err != nil {
		return nil, err
	}
	return b.publicAPI.NewAuthorizedAPI(token.Token, 1*time.Minute), nil
}

// storedTokenValue decrypts a stored token, or takes the unencrypted one of a sink from before the encryption.
func (b *Bridge) storedTokenValue(ctx context.Context, stored keboolasink.Token) (keboola.Token, error) {
	token, err := stored.DecryptToken(ctx, b.tokenEncryptor, cloudencrypt.Metadata{"sink": stored.String()})
	if err != nil {
		b.logger.Errorf(ctx, "cannot decrypt token: %s", err)
		if stored.Token == nil {
			return keboola.Token{}, errors.Wrap(err, "token decryption failed and unencrypted token is missing")
		}
		token = *stored.Token
	}
	return token, nil
}
