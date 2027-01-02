package keboola

import (
	"time"
)

// Config of the Keboolasink bridge.
type Config struct {
	// EventSendTimeout is a timeout to perform slice upload event or file import event.
	EventSendTimeout time.Duration `configKey:"eventSendTimeout" configUsage:"Timeout to perform upload send event of slice or import event of file"`
	JobLimit         int           `configKey:"jobLimit" configUsage:"Number of import jobs running in keboola for single sink"`
	Records          RecordsConfig `configKey:"records"`
}

// RecordsConfig runs sinks on authority records of Connection instead of a stored Storage token.
type RecordsConfig struct {
	// KubernetesTokenPath is needed wherever the token of a sink with a record is minted, also with MoveEnabled off.
	KubernetesTokenPath string        `configKey:"kubernetesTokenPath" configUsage:"Path to a projected Kubernetes ServiceAccount token for the authority records of sinks; empty disables them." validate:"required_if=MoveEnabled true"`
	MoveEnabled         bool          `configKey:"moveEnabled" configUsage:"Give a sink without an authority record one. A sink which has a record keeps using it when off."`
	Timeout             time.Duration `configKey:"timeout" configUsage:"Timeout of one call to Connection about the records of sinks." validate:"required"`
	RefreshBefore       time.Duration `configKey:"refreshBefore" configUsage:"A minted token is replaced this long before it expires; longer than the longest upload or load." validate:"required"`
	CleanupInterval     time.Duration `configKey:"cleanupInterval" configUsage:"How often the leftovers of the authority records of sinks are cleaned up." validate:"required"`
	OrphanGrace         time.Duration `configKey:"orphanGrace" configUsage:"A record which no sink names is revoked once it has been seen like that for this long; longer than the longest task of a sink and than a restore of etcd takes." validate:"required"`
}

func NewConfig() Config {
	return Config{
		EventSendTimeout: 30 * time.Second,
		JobLimit:         2,
		Records: RecordsConfig{
			Timeout: 30 * time.Second, RefreshBefore: time.Hour,
			CleanupInterval: 10 * time.Minute, OrphanGrace: 24 * time.Hour,
		},
	}
}
