package dependencies

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/spf13/cast"
	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/project"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/strhelper"
)

// projectScope dependencies container implements ProjectScope interface.
type projectScope struct {
	token             keboola.Token
	projectFeatures   keboola.FeaturesMap
	keboolaProjectAPI *keboola.AuthorizedAPI
}

type projectScopeDeps interface {
	BaseScope
	PublicScope
}

type projectScopeConfig struct {
	withoutMasterToken bool
	// exchangerHTTPClient is the HTTP client for the auth-bridge resolver calls of
	// ExchangeProgrammaticToken; nil falls back to the SDK default (http.DefaultClient).
	exchangerHTTPClient *http.Client
}

type ProjectScopeOption func(c *projectScopeConfig)

// WithoutMasterToken disables the requirement to provide a master token any valid token will be accepted.
func WithoutMasterToken() ProjectScopeOption {
	return func(c *projectScopeConfig) {
		c.withoutMasterToken = true
	}
}

// WithExchangerHTTPClient sets the HTTP client used for the auth-bridge resolver
// calls in ExchangeProgrammaticToken (keboola.WithExchangerHTTPClient). It lets a
// test route resolver calls through its own transport instead of swapping the
// process-wide http.DefaultTransport. Nil (the default) keeps the SDK fallback to
// http.DefaultClient.
func WithExchangerHTTPClient(client *http.Client) ProjectScopeOption {
	return func(c *projectScopeConfig) {
		c.exchangerHTTPClient = client
	}
}

func newProjectConfig(opts []ProjectScopeOption) projectScopeConfig {
	cfg := projectScopeConfig{}
	for _, o := range opts {
		o(&cfg)
	}
	return cfg
}

func NewProjectDeps(ctx context.Context, prjScp projectScopeDeps, tokenStr string, opts ...ProjectScopeOption) (v ProjectScope, err error) {
	ctx, span := prjScp.Telemetry().Tracer().Start(ctx, "keboola.go.common.dependencies.NewProjectScope")
	defer span.End(&err)

	// Set attributes before token verification
	reqSpan, _ := middleware.RequestSpan(ctx)
	if reqSpan != nil {
		_, stack, _ := strings.Cut(prjScp.StorageAPIHost(), ".")
		tokenID, _, _ := strings.Cut(tokenStr, "-")
		tokenID = strhelper.Truncate(tokenID, 10, "…")
		reqSpan.SetAttributes(
			attribute.String("keboola.project.stack", stack),
			attribute.String("keboola.storage.token.id", tokenID),
		)
	}

	// Verify token
	token, err := prjScp.KeboolaPublicAPI().VerifyTokenRequest(tokenStr).Send(ctx)
	if err != nil {
		return nil, err
	}

	ctx = setProjectScopeTelemetry(ctx, *token)

	prjScp.Logger().Debugf(ctx, "Storage API token is valid.")
	prjScp.Logger().Debugf(ctx, `Project id: "%d", project name: "%s".`, token.ProjectID(), token.ProjectName())

	return newProjectScope(ctx, prjScp, *token, opts...)
}

// setProjectScopeTelemetry records project/token attributes on the context and the
// request span once the token is known. Shared by the legacy verify path
// (NewProjectDeps) and the programmatic-token paths (ExchangeProgrammaticToken,
// NewProjectDepsFromBearer) so all produce identical telemetry. The project always
// comes from the token itself (token.ProjectID() == token.Owner.ID); the bearer and
// exchange paths reject a token whose owner project does not match the requested
// project before building the scope, so the attributes can never diverge.
func setProjectScopeTelemetry(ctx context.Context, token keboola.Token) context.Context {
	projectID := token.ProjectID()
	ctx = ctxattr.ContextWith(
		ctx,
		attribute.String("projectId", cast.ToString(projectID)),
		attribute.String("tokenId", token.ID),
	)

	if reqSpan, _ := middleware.RequestSpan(ctx); reqSpan != nil {
		reqSpan.SetAttributes(
			attribute.String("keboola.project.id", cast.ToString(projectID)),
			attribute.String("keboola.storage.token.id", token.ID),
			attribute.String("keboola.storage.token.description", token.Description),
			attribute.Bool("keboola.storage.token.is_master", token.IsMaster),
			attribute.String("keboola.project.name", token.Owner.Name),
		)
	}

	return ctx
}

// requireMasterToken enforces the master-token requirement read from the token detail.
// Shared by every project-scope builder (legacy verify, bearer, exchange) so the rule
// lives in exactly one place. It must run BEFORE the authorized API is built.
func requireMasterToken(cfg projectScopeConfig, token keboola.Token) error {
	if !cfg.withoutMasterToken && !token.IsMaster {
		return MasterTokenRequiredError{}
	}
	return nil
}

// newProjectScopeFromToken assembles the project scope from the token detail and the
// authorized API built from it. Shared by every project-scope builder so a new scope
// field is added in exactly one place.
func newProjectScopeFromToken(token keboola.Token, api *keboola.AuthorizedAPI) *projectScope {
	return &projectScope{
		token:             token,
		projectFeatures:   token.Owner.Features.ToMap(),
		keboolaProjectAPI: api,
	}
}

func newProjectScope(ctx context.Context, prjScp projectScopeDeps, token keboola.Token, opts ...ProjectScopeOption) (*projectScope, error) {
	cfg := newProjectConfig(opts)

	// Require master token
	if err := requireMasterToken(cfg, token); err != nil {
		return nil, err
	}

	httpClient := prjScp.HTTPClient()
	api, err := keboola.NewAuthorizedAPI(ctx, prjScp.StorageAPIHost(), token.Token, keboola.WithClient(&httpClient), keboola.WithOnSuccessTimeout(3*time.Minute))
	if err != nil {
		return nil, err
	}

	return newProjectScopeFromToken(token, api), nil
}

func (v *projectScope) check() {
	if v == nil {
		panic(errors.New("dependencies project scope is not initialized"))
	}
}

func (v *projectScope) ProjectBackends() []string {
	var backends []string

	if v.token.Owner.HasSnowflake {
		backends = append(backends, project.BackendSnowflake)
	}
	if v.token.Owner.HasBigquery {
		backends = append(backends, project.BackendBigQuery)
	}
	return backends
}

func (v *projectScope) FileStorageProvider() string {
	return v.token.Owner.FileStorageProvider
}

func (v *projectScope) ProjectID() keboola.ProjectID {
	v.check()
	return keboola.ProjectID(v.token.ProjectID())
}

func (v *projectScope) ProjectName() string {
	v.check()
	return v.token.ProjectName()
}

func (v *projectScope) ProjectFeatures() keboola.FeaturesMap {
	v.check()
	return v.projectFeatures
}

func (v *projectScope) StorageAPIToken() keboola.Token {
	v.check()
	return v.token
}

func (v *projectScope) StorageAPITokenID() string {
	v.check()
	return v.token.ID
}

func (v *projectScope) KeboolaProjectAPI() *keboola.AuthorizedAPI {
	v.check()
	return v.keboolaProjectAPI
}

type MasterTokenRequiredError struct{}

func (MasterTokenRequiredError) StatusCode() int {
	return http.StatusUnauthorized
}

func (MasterTokenRequiredError) Error() string {
	return "a master token of a project administrator is required"
}

func (MasterTokenRequiredError) ErrorName() string {
	return "masterTokenRequired"
}

func (MasterTokenRequiredError) ErrorUserMessage() string {
	return "Please provide a master token of a project administrator."
}
