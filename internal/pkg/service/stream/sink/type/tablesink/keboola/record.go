package keboola

import (
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
)

// SinkRecord names the authority record a sink runs on. It holds no secret, the tokens of the record are minted.
// It has its own key: a sink with a record has no stored Token.
type SinkRecord struct {
	key.SinkKey
	RecordID int `json:"recordId" validate:"required"`
	// BucketID is the bucket the record is narrowed to.
	BucketID keboola.BucketID `json:"bucketId"`
}
