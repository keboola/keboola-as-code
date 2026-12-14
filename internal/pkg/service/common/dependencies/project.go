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
	token keboola.Token
	// projectID is the explicit project the scope acts in. Zero means the project
	// is derived from the token itself (a legacy Storage token is project-scoped);
	// a non-zero value comes from the X-KBC-ProjectId header of a bearer request.
	projectID         keboola.ProjectID
	projectFeatures   keboola.FeaturesMap
	keboolaProjectAPI *keboola.AuthorizedAPI
}

type projectScopeDeps interface {
	BaseScope
	PublicScope
}

type projectScopeConfig struct {
	withoutMasterToken bool
}

type ProjectScopeOption func(c *projectScopeConfig)

// WithoutMasterToken disables the requirement to provide a master token any valid token will be accepted.
func WithoutMasterToken() ProjectScopeOption {
	return func(c *projectScopeConfig) {
		c.withoutMasterToken = true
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

	ctx = setProjectScopeTelemetry(ctx, *token, 0)

	prjScp.Logger().Debugf(ctx, "Storage API token is valid.")
	prjScp.Logger().Debugf(ctx, `Project id: "%d", project name: "%s".`, token.ProjectID(), token.ProjectName())

	return newProjectScope(ctx, prjScp, *token, opts...)
}

// setProjectScopeTelemetry records project/token attributes on the context and the
// request span once the token is known. Shared by the legacy verify path
// (NewProjectDeps) and the programmatic-token paths (ExchangeProgrammaticToken,
// NewProjectDepsFromBearer) so all produce identical telemetry. projectID is the
// explicit target project (e.g. from the X-KBC-ProjectId header); zero means the
// project is derived from the token itself. When an explicit project ID is given,
// it is used for the project attributes and the owner's name is not reported as the
// target project's name.
func setProjectScopeTelemetry(ctx context.Context, token keboola.Token, projectID int) context.Context {
	if projectID <= 0 {
		projectID = token.Owner.ID
	}
	ctx = ctxattr.ContextWith(
		ctx,
		attribute.String("projectId", cast.ToString(projectID)),
		attribute.String("tokenId", token.ID),
	)

	if reqSpan, _ := middleware.RequestSpan(ctx); reqSpan != nil {
		attrs := []attribute.KeyValue{
			attribute.String("keboola.project.id", cast.ToString(projectID)),
			attribute.String("keboola.storage.token.id", token.ID),
			attribute.String("keboola.storage.token.description", token.Description),
			attribute.Bool("keboola.storage.token.is_master", token.IsMaster),
		}
		if projectID == token.Owner.ID {
			// Only the token owner's own name is the project's name; for an explicit
			// target project the owner's name must not be used.
			attrs = append(attrs, attribute.String("keboola.project.name", token.Owner.Name))
		}
		reqSpan.SetAttributes(attrs...)
	}

	return ctx
}

func newProjectScope(ctx context.Context, prjScp projectScopeDeps, token keboola.Token, opts ...ProjectScopeOption) (*projectScope, error) {
	cfg := newProjectConfig(opts)

	// Require master token
	if !cfg.withoutMasterToken && !token.IsMaster {
		return nil, MasterTokenRequiredError{}
	}

	httpClient := prjScp.HTTPClient()
	api, err := keboola.NewAuthorizedAPI(ctx, prjScp.StorageAPIHost(), token.Token, keboola.WithClient(&httpClient), keboola.WithOnSuccessTimeout(3*time.Minute))
	if err != nil {
		return nil, err
	}
	v := &projectScope{
		token:             token,
		projectFeatures:   token.Owner.Features.ToMap(),
		keboolaProjectAPI: api,
	}

	return v, nil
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
	if v.projectID != 0 {
		return v.projectID
	}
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
