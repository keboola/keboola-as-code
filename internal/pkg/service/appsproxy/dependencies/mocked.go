package dependencies

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola/management"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	k8sfake "k8s.io/client-go/dynamic/fake"

	"github.com/keboola/keboola-as-code/internal/pkg/filesystem"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/config"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/dataapps/k8sapp"
	"github.com/keboola/keboola-as-code/internal/pkg/service/appsproxy/proxy/testutil/idptest"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/configmap"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/dependencies"
)

// mocked implements Mocked interface.
type mocked struct {
	dependencies.Mocked
	config        config.Config
	fakeK8sClient *k8sfake.FakeDynamicClient
	sessionStore  *redis.Client
	discovery     fakeDiscovery
	idpTransport  http.RoundTripper
}

// AuthProviderTransport implements authProviderTransportProvider.
func (v *mocked) AuthProviderTransport() http.RoundTripper {
	return v.idpTransport
}

// SessionStoreClient implements sessionStoreClientProvider: a test injects a plain client,
// because miniredis cannot answer the Sentinel commands of the production failover client.
func (v *mocked) SessionStoreClient() *redis.Client {
	return v.sessionStore
}

func (v *mocked) TestConfig() config.Config {
	return v.config
}

// TestFakeK8sClient returns the fake Kubernetes dynamic client used by this mock.
// Tests can use it to pre-populate App CRD objects and inspect PATCH actions.
func (v *mocked) TestFakeK8sClient() *k8sfake.FakeDynamicClient {
	return v.fakeK8sClient
}

// K8sDynamicClient implements k8sClientProvider, supplying the fake client to newServiceScope.
func (v *mocked) K8sDynamicClient() dynamic.Interface {
	return v.fakeK8sClient
}

// fakeDiscovery serves the CustomAppDomain resource only when the test created claims, so a stack without the CRD is
// the default.
type fakeDiscovery struct {
	customDomainsServed bool
}

func (d fakeDiscovery) ServerResourcesForGroupVersion(groupVersion string) (*metav1.APIResourceList, error) {
	resources := []metav1.APIResource{{Name: k8sapp.Resource}, {Name: k8sapp.SandboxResource}}
	if d.customDomainsServed {
		resources = append(resources, metav1.APIResource{Name: k8sapp.CustomAppDomainResource})
	}
	return &metav1.APIResourceList{GroupVersion: groupVersion, APIResources: resources}, nil
}

// K8sDiscovery implements k8sDiscoveryProvider.
func (v *mocked) K8sDiscovery() k8sapp.ResourceDiscovery {
	return v.discovery
}

func hasClaims(objects []runtime.Object) bool {
	for _, o := range objects {
		if u, ok := o.(*unstructured.Unstructured); ok && u.GetKind() == "CustomAppDomain" {
			return true
		}
	}
	return false
}

// writeTestServiceAccountToken creates a file with a fake Kubernetes ServiceAccount token,
// so tests exercise the same authentication path as the production code.
func writeTestServiceAccountToken(tb testing.TB) string {
	tb.Helper()

	path := filesystem.Join(tb.TempDir(), "token")
	require.NoError(tb, os.WriteFile(path, []byte("my-token"), 0o600))

	return path
}

// NewTestSessionStore starts a login session store on miniredis.
// The pool size and retries match the production client (sessionstore). The timeouts are longer:
// a loaded CI runner with -race can stall a miniredis reply past the production 500 ms, which turns into a 503.
func NewTestSessionStore(tb testing.TB) (*miniredis.Miniredis, *redis.Client) {
	tb.Helper()
	mr := miniredis.RunT(tb)
	client := redis.NewClient(&redis.Options{
		Addr:         mr.Addr(),
		DialTimeout:  5 * time.Second,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		PoolSize:     20,
		MaxRetries:   1,
	})
	return mr, client
}

// NewMockedServiceScope creates a mocked ServiceScope for tests. The login session store runs on miniredis.
func NewMockedServiceScope(tb testing.TB, ctx context.Context, cfg config.Config, opts ...dependencies.MockedOption) (ServiceScope, Mocked) {
	tb.Helper()
	return newMockedServiceScope(tb, ctx, cfg, nil, nil, opts...)
}

// NewMockedServiceScopeWithSessionStore creates a mocked ServiceScope that uses the given login session store client.
// The scope closes the client on shutdown.
func NewMockedServiceScopeWithSessionStore(tb testing.TB, ctx context.Context, cfg config.Config, client *redis.Client, initialK8sObjects []runtime.Object, opts ...dependencies.MockedOption) (ServiceScope, Mocked) {
	tb.Helper()
	return newMockedServiceScope(tb, ctx, cfg, client, initialK8sObjects, opts...)
}

// NewMockedServiceScopeWithK8sObjects creates a mocked ServiceScope with the fake Kubernetes client
// pre-populated with the given objects. The objects are available during the informer's initial list,
// which avoids the race between "initial list done" and "watch channel established" that would cause
// objects created via Create() immediately after WaitForCacheSync() to be silently dropped.
func NewMockedServiceScopeWithK8sObjects(tb testing.TB, ctx context.Context, cfg config.Config, initialK8sObjects []runtime.Object, opts ...dependencies.MockedOption) (ServiceScope, Mocked) {
	tb.Helper()
	return newMockedServiceScope(tb, ctx, cfg, nil, initialK8sObjects, opts...)
}

func newMockedServiceScope(tb testing.TB, ctx context.Context, cfg config.Config, sessionStore *redis.Client, initialK8sObjects []runtime.Object, opts ...dependencies.MockedOption) (ServiceScope, Mocked) {
	tb.Helper()

	commonMock := dependencies.NewMocked(tb, ctx, opts...)

	// Fill in missing fields
	if cfg.API.PublicURL == nil {
		var err error
		cfg.API.PublicURL, err = url.Parse("https://hub.keboola.local")
		require.NoError(tb, err)
	}
	if cfg.CookieSecretSalt == "" {
		cfg.CookieSecretSalt = "foo"
	}
	if cfg.CsrfTokenSalt == "" {
		cfg.CsrfTokenSalt = "bar"
	}
	if cfg.Sessions.UserIDHashKey == "" {
		cfg.Sessions.UserIDHashKey = "baz-baz-baz-baz-baz-baz-baz-baz-baz" // 35 chars, above the 32 minimum
	}
	if cfg.SandboxesAPI.URL == "" {
		cfg.SandboxesAPI.URL = "http://sandboxes-service-api.default.svc.cluster.local"
	}
	// The production path is not mounted in tests, so it is replaced by a temporary file.
	if path := cfg.ConnectionServiceAccountTokenPath; path == "" || path == management.DefaultServiceAccountTokenPath {
		cfg.ConnectionServiceAccountTokenPath = writeTestServiceAccountToken(tb)
	}
	if cfg.K8s.AppsNamespace == "" {
		cfg.K8s.AppsNamespace = "keboola"
	}
	if sessionStore == nil {
		_, sessionStore = NewTestSessionStore(tb)
	}
	// The injected client replaces the one built from this configuration, the values only pass the validation.
	if len(cfg.SessionStore.SentinelAddrs) == 0 {
		cfg.SessionStore.SentinelAddrs = []string{"sentinel.invalid:26379"}
	}
	if cfg.SessionStore.SentinelMasterName == "" {
		cfg.SessionStore.SentinelMasterName = "mymaster"
	}

	// Create fake K8s dynamic client. The App list kind is registered so the informer can list CRDs.
	// Pre-populated objects are included so the informer picks them up during the initial list,
	// avoiding a race with the watch channel setup.
	scheme := runtime.NewScheme()
	fakeClient := k8sfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		k8sapp.AppGVR():     "AppList",
		k8sapp.SandboxGVR(): "SandboxList",
		// The idle timer loop lists this kind; without it the reflector panics.
		k8sapp.IdleTimerGVR(): "IdleTimerList",
		// Listed only when discovery serves the resource, which it does when the test creates claims.
		k8sapp.CustomAppDomainGVR(): "CustomAppDomainList",
	}, initialK8sObjects...)

	// Validate config
	require.NoError(tb, configmap.ValidateAndNormalize(&cfg))

	mock := &mocked{Mocked: commonMock, config: cfg, fakeK8sClient: fakeClient, sessionStore: sessionStore, discovery: fakeDiscovery{customDomainsServed: hasClaims(initialK8sObjects)}, idpTransport: idptest.Transport()}

	scope, err := newServiceScope(ctx, mock, cfg)
	require.NoError(tb, err)

	mock.DebugLogger().Truncate()
	if !commonMock.UseRealAPIs() {
		mock.MockedHTTPTransport().Reset()
	}
	return scope, mock
}
