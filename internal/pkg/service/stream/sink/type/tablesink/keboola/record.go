package keboola

import (
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
)

// SinkRecord names the authority record a sink runs on. It holds no secret, the tokens of the record are minted.
// It has its own key: a sink with a record has no stored Token.
//
// The same shape names a record which waits to be revoked.
type SinkRecord struct {
	key.SinkKey
	RecordID int `json:"recordId" validate:"required"`
	// BucketID is the bucket the record is narrowed to.
	BucketID keboola.BucketID `json:"bucketId"`
	// Ended is a sink which was disabled or deleted: its record is revoked, and enabling it makes a new one.
	Ended bool `json:"ended,omitempty"`
}

// OldToken is the stored token of a sink which runs on a record or is stopped, kept until Connection has deleted it.
type OldToken struct {
	Token
	// Refused is a token which Connection does not take for the one of the sink: it stays, and is not tried again.
	Refused bool `json:"refused,omitempty"`
}
