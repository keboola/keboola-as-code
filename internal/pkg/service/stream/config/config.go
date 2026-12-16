package config

import (
	"net/url"
	"time"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/distribution"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdclient"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/task"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/encryption"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/source"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry/datadog"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry/metric/prometheus"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry/pprof"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/strhelper"
)

const DefaultWatchInterval = time.Minute * 5

// Config of the Stream services.
type Config struct {
	DebugLog               bool                `configKey:"debugLog"  configUsage:"Enable logging at DEBUG level."`
	DebugHTTPClient        bool                `configKey:"debugHTTPClient" configUsage:"Log HTTP client requests and responses as debug messages."`
	NodeID                 string              `configKey:"nodeID" configUsage:"Unique ID of the node in the cluster." validate:"required"`
	WatchTelemetryInterval time.Duration       `configKey:"watchTelemetryInterval" configUsage:"Interval for sending telemetry data."`
	Hostname               string              `configKey:"hostname" configUsage:"Hostname for communication between nodes." validate:"required"`
	StorageAPIHost         string              `configKey:"storageApiHost" configUsage:"Storage API host." validate:"required,hostname"`
	PProf                  pprof.Config        `configKey:"pprof"`
	Datadog                datadog.Config      `configKey:"datadog"`
	Etcd                   etcdclient.Config   `configKey:"etcd"`
	Metrics                prometheus.Config   `configKey:"metrics"`
	API                    API                 `configKey:"api"`
	Distribution           distribution.Config `configKey:"distribution"`
	Source                 source.Config       `configKey:"source"`
	Sink                   sink.Config         `configKey:"sink"`
	Storage                storage.Config      `configKey:"storage"`
	Encryption             encryption.Config   `configKey:"encryption"`
}

type Patch struct {
	Source  *source.ConfigPatch  `json:"source,omitempty"`
	Sink    *sink.ConfigPatch    `json:"sink,omitempty"`
	Storage *storage.ConfigPatch `json:"storage,omitempty"`
}

type API struct {
	Listen    string          `configKey:"listen" configUsage:"Listen address of the configuration HTTP API." validate:"required,hostname_port"`
	PublicURL *url.URL        `configKey:"publicUrl" configUsage:"Public URL of the configuration HTTP API for link generation." validate:"required"`
	Task      task.NodeConfig `configKey:"task" configUsage:"Background tasks configuration." validate:"required"`
	// KubernetesTokenPath points to a projected Kubernetes ServiceAccount token whose
	// mapping carries the internal:auth-bridge:resolve-storage-token scope. When set,
	// programmatic tokens (kbc_at_*/kbc_pat_*) are exchanged for the project's Storage
	// token via Connection's auth-bridge; empty disables programmatic-token support.
	KubernetesTokenPath string `configKey:"kubernetesTokenPath" configUsage:"Path to a projected Kubernetes ServiceAccount token enabling programmatic-token (kbc_at_*/kbc_pat_*) exchange; empty disables it."`
	// BearerProjectScope selects the second project-scope builder for programmatic tokens
	// (kbc_at_*/kbc_pat_*): the bearer is verified via tokens/verify called with the bearer
	// and the X-KBC-ProjectId header, and the project scope then sends both headers on every
	// outgoing request, instead of exchanging the token via the auth-bridge. Off by default;
	// when off, the exchange path is used, which rejects with 403 a resolved token whose
	// owner project does not match the requested project ID.
	//
	// KNOWN LIMITATION (DMD-3514): with the flag on, async source/sink tasks keep using the
	// caller's short-lived bearer after the request returns (up to the task timeout). If the
	// bearer expires or is revoked mid-task, DeleteSource has already purged the definitions,
	// so the cascade cleanup gets 401 and leaves orphaned tables and buckets. The flag
	// defaults to false in this PR and MUST NOT be enabled in production until follow-up
	// PR #2735 (DMD-3521, Stream pass-on) lands, which explicitly forces the auth-bridge
	// exchange for async source/sink tasks (including the DeleteSource cascade cleanup)
	// while keeping request-time calls on bearer pass-on.
	BearerProjectScope bool `configKey:"bearerProjectScope" configUsage:"Use the bearer project-scope builder for programmatic tokens (kbc_at_*/kbc_pat_*) instead of the auth-bridge exchange; off by default. Do NOT enable in production until PR #2735 (DMD-3521) lands: async source/sink tasks would otherwise keep using the caller's short-lived bearer and can leave orphaned tables/buckets on mid-task expiry."`
}

func New() Config {
	return Config{
		DebugLog:        false,
		DebugHTTPClient: false,
		NodeID:          "",
		StorageAPIHost:  "",
		PProf:           pprof.NewConfig(),
		Datadog:         datadog.NewConfig(),
		Etcd:            etcdclient.NewConfig(),
		Metrics:         prometheus.NewConfig(),
		API: API{
			Listen:    "0.0.0.0:8000",
			PublicURL: &url.URL{Scheme: "http", Host: "localhost:8000"},
			Task:      task.NewNodeConfig(),
		},
		Distribution:           distribution.NewConfig(),
		Source:                 source.NewConfig(),
		Sink:                   sink.NewConfig(),
		Storage:                storage.NewConfig(),
		Encryption:             encryption.NewConfig(),
		WatchTelemetryInterval: DefaultWatchInterval,
	}
}

func (c *API) Normalize() {
	if c.PublicURL != nil {
		c.PublicURL.Host = strhelper.NormalizeHost(c.PublicURL.Host)
		if c.PublicURL.Scheme == "" {
			c.PublicURL.Scheme = "https"
		}
	}
}

func (c *API) Validate() error {
	errs := errors.NewMultiError()
	if c.PublicURL == nil || c.PublicURL.String() == "" {
		errs.Append(errors.New("public address is not set"))
	}
	return errs.ErrorOrNil()
}
