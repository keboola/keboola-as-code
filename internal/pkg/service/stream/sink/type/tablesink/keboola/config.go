package keboola

import (
	"time"
)

// Config of the Keboolasink bridge.
type Config struct {
	// EventSendTimeout is a timeout to perform slice upload event or file import event.
	EventSendTimeout time.Duration `configKey:"eventSendTimeout" configUsage:"Timeout to perform upload send event of slice or import event of file"`
	JobLimit         int           `configKey:"jobLimit" configUsage:"Number of import jobs running in keboola for single sink"`
	// FollowUpByService makes the follow-up steps of an operation the job of the service: it removes the token of a sink
	// with its own identity, and it refuses a source deletion with destination objects before anything is changed.
	FollowUpByService         bool          `configKey:"followUpByService" configUsage:"Remove the token of a sink with the identity of the service and check the right to destination objects before a source deletion."`
	TokenRemovalRetryInterval time.Duration `configKey:"tokenRemovalRetryInterval" configUsage:"How often a failed removal of a sink token is repeated." validate:"required"`

	TokenRemovalRefusedRetryInterval time.Duration `configKey:"tokenRemovalRefusedRetryInterval" configUsage:"How often a removal of a sink token which Connection refused is repeated." validate:"required"`
	TokenRemovalTimeout              time.Duration `configKey:"tokenRemovalTimeout" configUsage:"Timeout of one request which removes a sink token with the identity of the service." validate:"required"`
	TokenRemovalFirstAttemptsTimeout time.Duration `configKey:"tokenRemovalFirstAttemptsTimeout" configUsage:"Time one operation spends on the first removals of its sink tokens, the rest is left to the repeating." validate:"required"`
	TokenRemovalRecordTimeout        time.Duration `configKey:"tokenRemovalRecordTimeout" configUsage:"Timeout of a write of a token removal record, independent of the time left to the operation." validate:"required"`
	TokenRemovalRetryMaxFailures     int           `configKey:"tokenRemovalRetryMaxFailures" configUsage:"A pass of repeated removals ends after this many failures in a row which are not about one token." validate:"required,min=1"`
}

func NewConfig() Config {
	return Config{
		EventSendTimeout: 30 * time.Second,
		JobLimit:         2,

		TokenRemovalRetryInterval:        5 * time.Minute,
		TokenRemovalRefusedRetryInterval: 24 * time.Hour,
		TokenRemovalTimeout:              30 * time.Second,
		TokenRemovalFirstAttemptsTimeout: 30 * time.Second,
		TokenRemovalRecordTimeout:        10 * time.Second,
		TokenRemovalRetryMaxFailures:     3,
	}
}
