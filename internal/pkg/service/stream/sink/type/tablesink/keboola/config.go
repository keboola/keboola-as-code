package keboola

import (
	"time"
)

// Config of the Keboolasink bridge.
type Config struct {
	// EventSendTimeout is a timeout to perform slice upload event or file import event.
	EventSendTimeout          time.Duration `configKey:"eventSendTimeout" configUsage:"Timeout to perform upload send event of slice or import event of file"`
	JobLimit                  int           `configKey:"jobLimit" configUsage:"Number of import jobs running in keboola for single sink"`
	TokenRemovalRetryInterval time.Duration `configKey:"tokenRemovalRetryInterval" configUsage:"How often a failed removal of a sink token is repeated." validate:"required,minDuration=1m,maxDuration=24h"`
	TokenRemovalRecordTimeout time.Duration `configKey:"tokenRemovalRecordTimeout" configUsage:"Timeout of a write of a token removal record, independent of the time left to the operation." validate:"required,minDuration=1s,maxDuration=60s"`
}

func NewConfig() Config {
	return Config{
		EventSendTimeout: 30 * time.Second,
		JobLimit:         2,

		TokenRemovalRetryInterval: 5 * time.Minute,
		TokenRemovalRecordTimeout: 10 * time.Second,
	}
}
