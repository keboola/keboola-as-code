// Package dependencies provides dependencies for Apps Proxy.
//
// # Dependency Containers
//
// This package extends common dependencies from [pkg/github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies].
//
// Following dependencies containers are implemented:
//   - [ServiceScope] long-lived dependencies that exist during the entire run of the proxy server.
//
// Dependency containers creation:
//   - [ServiceScope] is created at startup in main.go.
//
// The package also provides mocked dependency implementations for tests:
//   - [NewMockedServiceScope]
package dependencies

import (
	"context"
	"io"
	"net/http"

	"github.com/jonboulle/clockwork"
	"github.com/keboola/keboola-sdk-go/v2/pkg/client"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola/management"
	"github.com/redis/go-redis/v9"
	"k8s.io/client-go/dynamic"
	k8sfake "k8s.io/client-go/dynamic/fake"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/api"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/appconfig"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/apptoken"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/idletimer"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/k8sapp"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/sessions"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/wakeup"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/apphandler"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/apphandler/authproxy"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/apphandler/upstream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/pagewriter"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/transport"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/sessionstore"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpclient"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/servicectx"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/ulid"
)

const (
	userAgent = "keboola-apps-proxy"
)

type ctxKey string

const (
	PublicRequestScopeCtxKey  = ctxKey("PublicRequestScope")
	ProjectRequestScopeCtxKey = ctxKey("ProjectRequestScope")
)

// PublicRequestScope interface provides dependencies for a public request that doesn't need the Storage API token.
// The container exists only during request processing.
type PublicRequestScope interface {
	ServiceScope
	dependencies.RequestInfo
}

// ProjectRequestScope interface provides dependencies for an request authenticated by the Storage API token.
// The container exists only during request processing.
type ProjectRequestScope interface {
	PublicRequestScope
	dependencies.ProjectScope
}

// ServiceScope interface provides dependencies for Apps Proxy server.
// The container exists during the entire run of the Apps Proxy server.
type ServiceScope interface {
	dependencies.BaseScope
	Config() config.Config
	AppsAPI() *api.API
	AppHandlers() *apphandler.Manager
	AppConfigLoader() appconfig.Loader
	UpstreamTransport() http.RoundTripper
	UpstreamManager() *upstream.Manager
	AuthProxyManager() *authproxy.Manager
	PageWriter() *pagewriter.Writer
	WakeupManager() *wakeup.Manager
	AppStateWatcher() *k8sapp.StateWatcher
	CustomHosts() *k8sapp.CustomHosts
	SessionsManager() *sessions.Manager
	IdleTimerRecorder() *idletimer.Recorder
	AppTokenMinter() *apptoken.Minter
	AuthProviderHTTPClient() client.Client
	SessionStoreClient() *redis.Client
	SessionStoreChecker() *sessionstore.Checker
	SessionStoreMetrics() *sessionstore.Metrics
}

type Mocked interface {
	dependencies.Mocked
	TestConfig() config.Config
	TestFakeK8sClient() *k8sfake.FakeDynamicClient
}

// serviceScope implements APIScope interface.
type serviceScope struct {
	parentScopes
	config            config.Config
	appsAPI           *api.API
	appHandlers       *apphandler.Manager
	upstreamTransport http.RoundTripper
	upstreamManager   *upstream.Manager
	authProxyManager  *authproxy.Manager
	pageWriter        *pagewriter.Writer
	appConfigLoader   appconfig.Loader
	wakeupManager     *wakeup.Manager
	appStateWatcher   *k8sapp.StateWatcher
	customHosts       *k8sapp.CustomHosts
	sessionsManager   *sessions.Manager
	idleTimerRecorder *idletimer.Recorder
	appTokenMinter    *apptoken.Minter
	authProviderHTTP  client.Client
	sessionStore      *redis.Client
	storeChecker      *sessionstore.Checker
	storeMetrics      *sessionstore.Metrics
}

type parentScopes interface {
	dependencies.BaseScope
}

// k8sClientProvider is optionally implemented by parentScopes to supply an already-constructed
// dynamic client (used in tests to inject a fake client without real kubeconfig).
type k8sClientProvider interface {
	K8sDynamicClient() dynamic.Interface
}

// k8sDiscoveryProvider is optionally implemented by parentScopes to supply an already-constructed discovery client.
type k8sDiscoveryProvider interface {
	K8sDiscovery() k8sapp.ResourceDiscovery
}

type sessionStoreClientProvider interface {
	SessionStoreClient() *redis.Client
}

// authProviderTransportProvider is optionally implemented by parentScopes to route requests
// to test identity providers.
type authProviderTransportProvider interface {
	AuthProviderTransport() http.RoundTripper
}

type parentScopesImpl struct {
	dependencies.BaseScope
}

func NewServiceScope(
	ctx context.Context,
	cfg config.Config,
	proc *servicectx.Process,
	logger log.Logger,
	tel telemetry.Telemetry,
	stdout io.Writer,
	stderr io.Writer,
) (v ServiceScope, err error) {
	parentScp := newParentScopes(ctx, cfg, proc, logger, tel, stdout, stderr)
	return newServiceScope(ctx, parentScp, cfg)
}

func newParentScopes(
	ctx context.Context,
	cfg config.Config,
	proc *servicectx.Process,
	logger log.Logger,
	tel telemetry.Telemetry,
	stdout io.Writer,
	stderr io.Writer,
) (v parentScopes) {
	ctx, span := tel.Tracer().Start(ctx, "keboola.go.appsproxy.dependencies.newParentScopes")
	defer span.End(nil)

	httpClient := httpclient.New(
		httpclient.WithoutForcedHTTP2(), // We're currently unable to connect to Sandboxes Service using HTTP2.
		httpclient.WithTelemetry(tel),
		httpclient.WithUserAgent(userAgent),
		func(c *httpclient.Config) {
			if cfg.DebugLog {
				httpclient.WithDebugOutput(stdout)(c)
			}
			if cfg.DebugHTTPClient {
				httpclient.WithDumpOutput(stdout)(c)
			}
		},
	)

	d := &parentScopesImpl{}
	d.BaseScope = dependencies.NewBaseScope(
		ctx,
		logger,
		tel,
		stdout,
		stderr,
		clockwork.NewRealClock(),
		proc,
		httpClient,
		ulid.NewDefaultGenerator(),
	)
	return d
}

func newServiceScope(ctx context.Context, parentScp parentScopes, cfg config.Config) (v *serviceScope, err error) {
	_, span := parentScp.Telemetry().Tracer().Start(ctx, "keboola.go.appsproxy.dependencies.newServiceScope")
	defer span.End(&err)

	d := &serviceScope{}
	d.parentScopes = parentScp
	d.config = cfg

	d.upstreamTransport, err = transport.New(d, cfg.Upstream.HTTPTimeout)
	if err != nil {
		return nil, err
	}

	d.pageWriter, err = pagewriter.New(d)
	if err != nil {
		return nil, err
	}

	// The Sandboxes API is called with the projected Kubernetes ServiceAccount token,
	// it is read from the file per request, so a rotated token needs no restart.
	d.appsAPI = api.New(
		d.HTTPClient(),
		cfg.SandboxesAPI.URL,
		management.NewKeboolaServiceAccountAuth(cfg.ConnectionServiceAccountTokenPath),
	)
	d.appConfigLoader = appconfig.NewLoader(d)

	var k8sClient dynamic.Interface
	if provider, ok := parentScp.(k8sClientProvider); ok {
		k8sClient = provider.K8sDynamicClient()
	} else {
		k8sClient, err = k8sapp.NewDynamicClient(cfg.K8s.Kubeconfig)
		if err != nil {
			return nil, err
		}
	}
	d.appStateWatcher = k8sapp.NewStateWatcher(d, k8sClient, cfg.K8s.AppsNamespace)

	var k8sDiscovery k8sapp.ResourceDiscovery
	if provider, ok := parentScp.(k8sDiscoveryProvider); ok {
		k8sDiscovery = provider.K8sDiscovery()
	} else {
		k8sDiscovery, err = k8sapp.NewDiscoveryClient(cfg.K8s.Kubeconfig)
		if err != nil {
			return nil, err
		}
	}
	d.customHosts = k8sapp.NewCustomHosts(d, k8sClient, k8sDiscovery, cfg.K8s.AppsNamespace, cfg.API.PublicURL.Host)

	if provider, ok := parentScp.(sessionStoreClientProvider); ok && provider.SessionStoreClient() != nil {
		d.sessionStore = provider.SessionStoreClient()
	} else {
		d.sessionStore = sessionstore.NewClient(cfg.SessionStore)
	}
	d.startSessionStore(ctx)

	d.appTokenMinter, err = apptoken.NewMinter(d)
	if err != nil {
		return nil, err
	}

	var authProviderTransport http.RoundTripper = transport.NewPublicOnlyTransport()
	if provider, ok := parentScp.(authProviderTransportProvider); ok && provider.AuthProviderTransport() != nil {
		authProviderTransport = provider.AuthProviderTransport()
	}
	d.authProviderHTTP = d.HTTPClient().WithTransport(authProviderTransport)

	d.wakeupManager = wakeup.NewManager(d)
	d.idleTimerRecorder = idletimer.NewRecorder(d, k8sClient)
	idletimer.NewSuspender(d, k8sClient, d.idleTimerRecorder)
	d.sessionsManager = sessions.NewManager(ctx, d)
	d.authProxyManager = authproxy.NewManager(d)
	d.upstreamManager = upstream.NewManager(d)
	d.appHandlers = apphandler.NewManager(d)

	return d, nil
}

func (v *serviceScope) Config() config.Config {
	return v.config
}

func (v *serviceScope) AppsAPI() *api.API {
	return v.appsAPI
}

func (v *serviceScope) AppHandlers() *apphandler.Manager {
	return v.appHandlers
}

func (v *serviceScope) AppConfigLoader() appconfig.Loader {
	return v.appConfigLoader
}

func (v *serviceScope) UpstreamTransport() http.RoundTripper {
	return v.upstreamTransport
}

func (v *serviceScope) UpstreamManager() *upstream.Manager {
	return v.upstreamManager
}

func (v *serviceScope) AuthProviderHTTPClient() client.Client {
	return v.authProviderHTTP
}

func (v *serviceScope) AuthProxyManager() *authproxy.Manager {
	return v.authProxyManager
}

func (v *serviceScope) PageWriter() *pagewriter.Writer {
	return v.pageWriter
}

func (v *serviceScope) WakeupManager() *wakeup.Manager {
	return v.wakeupManager
}

func (v *serviceScope) CustomHosts() *k8sapp.CustomHosts {
	return v.customHosts
}

func (v *serviceScope) AppStateWatcher() *k8sapp.StateWatcher {
	return v.appStateWatcher
}

func (v *serviceScope) IdleTimerRecorder() *idletimer.Recorder {
	return v.idleTimerRecorder
}

func (v *serviceScope) AppTokenMinter() *apptoken.Minter {
	return v.appTokenMinter
}

func (v *serviceScope) SessionsManager() *sessions.Manager {
	return v.sessionsManager
}

func (v *serviceScope) SessionStoreClient() *redis.Client {
	return v.sessionStore
}

func (v *serviceScope) startSessionStore(ctx context.Context) {
	// Registered before the HTTP server, so it runs after the server has drained (LIFO).
	v.Process().OnShutdown(func(ctx context.Context) {
		if err := v.sessionStore.Close(); err != nil {
			v.Logger().Warnf(ctx, "cannot close session store client: %s", err)
		}
	})

	v.storeChecker = sessionstore.NewChecker(v.Logger().WithComponent("sessionstore"), v.Clock(), v.sessionStore)
	v.storeMetrics = sessionstore.NewMetrics(v.Telemetry().Meter(), v.sessionStore, v.storeChecker)
	checkerCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	v.Process().OnShutdown(func(context.Context) { cancel(errors.New("shutdown")) })
	v.storeChecker.Start(checkerCtx)
}

func (v *serviceScope) SessionStoreChecker() *sessionstore.Checker {
	return v.storeChecker
}

func (v *serviceScope) SessionStoreMetrics() *sessionstore.Metrics {
	return v.storeMetrics
}
