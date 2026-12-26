package config

import (
	"net/netip"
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
	// BearerProjectScope selects the project-scope builder for programmatic tokens
	// (kbc_at_*/kbc_pat_*): the bearer is verified via tokens/verify called with the bearer
	// and the X-KBC-ProjectId header, and the project scope then sends both headers on every
	// outgoing request, instead of exchanging the token via the auth-bridge. On by default;
	// when off, the exchange path is used unchanged. Programmatic-token support requires
	// KubernetesTokenPath to be set either way. All 12 sink/source token-mutating endpoints
	// always keep the auth-bridge exchange regardless of this flag, because sink tasks
	// persist a Storage token for background execution.
	BearerProjectScope bool       `configKey:"bearerProjectScope" configUsage:"Use the bearer project-scope builder for programmatic tokens (kbc_at_*/kbc_pat_*) instead of the auth-bridge exchange; on by default, requires kubernetesTokenPath. All sink/source token-mutating endpoints always keep the exchange."`
	AuthzCheck         AuthzCheck `configKey:"authzCheck"`
}

// AuthzCheck lets Connection decide who may manage streams, by the authorization stage of the project.
type AuthzCheck struct {
	Enabled           bool          `configKey:"enabled" configUsage:"Ask Connection who may manage streams in projects past the legacy authorization stage."`
	Timeout           time.Duration `configKey:"timeout" configUsage:"Timeout of one attempt of a call whose answer decides."`
	ShadowTimeout     time.Duration `configKey:"shadowTimeout" configUsage:"Timeout of a comparison for a project in the shadow stage."`
	ShadowConcurrency int           `configKey:"shadowConcurrency" configUsage:"Number of comparisons which may run at once."`
	TrustedProxies    []string      `configKey:"trustedProxies" configUsage:"Networks (CIDR) of the proxies in front of the API, the address of the user is read through them."`
}

// ProxyNetworks reads TrustedProxies. The error names every network which cannot be read.
func (c AuthzCheck) ProxyNetworks() ([]netip.Prefix, error) {
	errs := errors.NewMultiError()
	networks := make([]netip.Prefix, 0, len(c.TrustedProxies))
	for _, cidr := range c.TrustedProxies {
		network, err := netip.ParsePrefix(cidr)
		if err != nil {
			errs.Append(errors.Errorf("invalid trusted proxy network: %w", err))
			continue
		}
		networks = append(networks, network)
	}
	if err := errs.ErrorOrNil(); err != nil {
		return nil, err
	}
	return networks, nil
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
			Listen:             "0.0.0.0:8000",
			PublicURL:          &url.URL{Scheme: "http", Host: "localhost:8000"},
			Task:               task.NewNodeConfig(),
			BearerProjectScope: true,
			AuthzCheck: AuthzCheck{
				Timeout:           5 * time.Second,
				ShadowTimeout:     2 * time.Second,
				ShadowConcurrency: 32,
			},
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
	if c.AuthzCheck.Enabled {
		if c.KubernetesTokenPath == "" {
			errs.Append(errors.New("kubernetes token path must be set when the authorization check is enabled"))
		}
		if len(c.AuthzCheck.TrustedProxies) == 0 {
			errs.Append(errors.New("trusted proxies must be set when the authorization check is enabled"))
		}
		if _, err := c.AuthzCheck.ProxyNetworks(); err != nil {
			errs.Append(err)
		}
		if c.AuthzCheck.Timeout <= 0 || c.AuthzCheck.ShadowTimeout <= 0 || c.AuthzCheck.ShadowConcurrency <= 0 {
			errs.Append(errors.New("timeouts and concurrency of the authorization check must be positive"))
		}
	}
	return errs.ErrorOrNil()
}
