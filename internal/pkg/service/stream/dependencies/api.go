package dependencies

import (
	"context"
	"net/http"
	"net/netip"
	"net/url"
	"testing"

	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"
	"github.com/stretchr/testify/require"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
)

// apiSCope implements APIScope interface.
type apiScope struct {
	ServiceScope
	dependencies.DistributionScope
	dependencies.TaskScope
	logger              log.Logger
	apiPublicURL        *url.URL
	httpSourcePublicURL *url.URL
	kubernetesTokenPath string
	bearerProjectScope  bool
	exchangerHTTPClient *http.Client
	authzCheck          *kbauthz.Client
	authzCheckConfig    config.AuthzCheck
	trustedProxies      []netip.Prefix
}

func NewAPIScope(serviceScp ServiceScope, distScp dependencies.DistributionScope, taskScp dependencies.TaskScope, cfg config.Config) (v APIScope, err error) {
	return newAPIScope(serviceScp, distScp, taskScp, cfg, nil)
}

func NewMockedAPIScope(tb testing.TB, ctx context.Context, opts ...dependencies.MockedOption) (APIScope, Mocked) {
	tb.Helper()
	return NewMockedAPIScopeWithConfig(tb, ctx, nil, opts...)
}

func NewMockedAPIScopeWithConfig(tb testing.TB, ctx context.Context, modifyConfig func(*config.Config), opts ...dependencies.MockedOption) (APIScope, Mocked) {
	tb.Helper()

	svcScp, mock := NewMockedServiceScopeWithConfig(tb, ctx, modifyConfig, opts...)

	distScp := dependencies.NewDistributionScope(mock.TestConfig().NodeID, mock.TestConfig().Distribution, svcScp)

	tasksScp, err := dependencies.NewTaskScope(ctx, mock.TestConfig().NodeID, exceptionIDPrefix, svcScp, svcScp, distScp, mock.TestConfig().API.Task)
	require.NoError(tb, err)

	apiScp, err := newAPIScope(svcScp, distScp, tasksScp, mock.TestConfig(), mock.ExchangerHTTPClient())
	require.NoError(tb, err)

	mock.DebugLogger().Truncate()
	return apiScp, mock
}

func newAPIScope(svcScope ServiceScope, distScp dependencies.DistributionScope, tasksScp dependencies.TaskScope, cfg config.Config, exchangerHTTPClient *http.Client) (APIScope, error) {
	d := &apiScope{}

	d.ServiceScope = svcScope

	d.DistributionScope = distScp

	d.TaskScope = tasksScp

	d.logger = svcScope.Logger().WithComponent("api")

	d.apiPublicURL = cfg.API.PublicURL

	d.httpSourcePublicURL = cfg.Source.HTTP.PublicURL

	d.kubernetesTokenPath = cfg.API.KubernetesTokenPath
	d.bearerProjectScope = cfg.API.BearerProjectScope
	d.exchangerHTTPClient = exchangerHTTPClient

	authzCheck, err := newAuthzCheck(cfg, d.logger, exchangerHTTPClient)
	if err != nil {
		return nil, err
	}
	d.authzCheck = authzCheck
	d.authzCheckConfig = cfg.API.AuthzCheck
	if cfg.API.AuthzCheck.Enabled {
		if d.trustedProxies, err = parseTrustedProxies(cfg.API.AuthzCheck.TrustedProxies); err != nil {
			return nil, err
		}
	}
	svcScope.Process().OnShutdown(func(ctx context.Context) {
		if err := authzCheck.Close(ctx); err != nil {
			d.logger.Warnf(ctx, "authorization comparisons did not finish: %s", err)
		}
	})
	return d, nil
}

func (v *apiScope) AuthzCheck() *kbauthz.Client {
	return v.authzCheck
}

func (v *apiScope) AuthzCheckEnabled() bool {
	return v.authzCheckConfig.Enabled
}

func (v *apiScope) AuthzTrustedProxies() []netip.Prefix {
	return v.trustedProxies
}

func (v *apiScope) Logger() log.Logger {
	return v.logger
}

func (v *apiScope) APIPublicURL() *url.URL {
	out, _ := url.Parse(v.apiPublicURL.String()) // clone
	return out
}

func (v *apiScope) HTTPSourcePublicURL() *url.URL {
	out, _ := url.Parse(v.httpSourcePublicURL.String()) // clone
	return out
}

func (v *apiScope) KubernetesTokenPath() string {
	return v.kubernetesTokenPath
}

func (v *apiScope) BearerProjectScope() bool {
	return v.bearerProjectScope
}

func (v *apiScope) ExchangerHTTPClient() *http.Client {
	return v.exchangerHTTPClient
}
