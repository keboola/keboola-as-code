package dependencies

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola/management"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// IsProgrammaticToken reports whether the raw token value is a Connection
// programmatic bearer token (kbc_at_* / kbc_pat_*). It tolerates a "Bearer "
// prefix, so both raw tokens and Authorization header values match. Thin
// re-export so callers (auth handlers) don't import the SDK keboola package
// directly just for this gate.
func IsProgrammaticToken(token string) bool {
	return keboola.IsProgrammaticToken(token)
}

// ExchangeProgrammaticToken exchanges a Connection programmatic token
// (kbc_at_* / kbc_pat_*) for the target project's legacy Storage token via
// Connection's auth-bridge resolver, then builds a ProjectScope from the
// resolved token.
//
// saTokenPath is the projected Kubernetes ServiceAccount token the service
// authenticates itself with (its mapping must carry the
// internal:auth-bridge:resolve-storage-token scope); it is read per call so
// kubelet rotation needs no restart. projectID names the target project,
// because a programmatic token is not project-scoped on its own.
//
// The resolver returns the full token detail alongside the legacy token, so the
// scope is built directly from it — no redundant tokens/verify round-trip.
// Exchange failures carry the client-facing HTTP status (401/403/...) from the
// resolver's ClientStatusCode(), so the error writer maps them correctly instead
// of defaulting to 500.
func ExchangeProgrammaticToken(ctx context.Context, prjScp projectScopeDeps, saTokenPath, subjectToken string, projectID int, opts ...ProjectScopeOption) (ProjectScope, error) {
	if saTokenPath == "" {
		// The service does not accept programmatic tokens; surface a 400 rather than
		// a 500, so this client error is not logged at Error level / alerted on.
		return nil, svcerrors.WrapWithStatusCode(
			errors.New("programmatic token exchange is not configured (no service account token path)"),
			http.StatusBadRequest,
		)
	}

	// ponytail: a fresh exchanger per request — NewKeboolaServiceAccountAuth reads
	// the SA token file per call anyway, and exchange is not on the hot path.
	// Cache it on the scope if it ever shows up in a profile.
	cfg := newProjectConfig(opts)
	var exchangerOpts []keboola.StorageTokenExchangerOption
	if cfg.exchangerHTTPClient != nil {
		// Pass the client through instead of relying on the SDK's http.DefaultClient
		// fallback, so tests can set their own transport without swapping globals.
		exchangerOpts = append(exchangerOpts, keboola.WithExchangerHTTPClient(cfg.exchangerHTTPClient))
	}
	exchanger, err := keboola.NewStorageTokenExchanger(
		connectionURL(prjScp.StorageAPIHost()),
		management.NewKeboolaServiceAccountAuth(saTokenPath),
		exchangerOpts...,
	)
	if err != nil {
		return nil, err
	}

	res, err := exchanger.Exchange(ctx, subjectToken, projectID)
	if err != nil {
		// Map resolver failures (invalid token → 401, no project access → 403, ...)
		// to the proper HTTP status; without this they fall through to 500.
		var exErr *keboola.StorageTokenExchangeError
		if errors.As(err, &exErr) {
			return nil, svcerrors.WrapWithStatusCode(err, exErr.ClientStatusCode())
		}
		return nil, err
	}

	// The exchanged token must belong to the target project named by projectID
	// (token.ProjectID() returns token.Owner.ID); a mismatch would make the scope
	// act in one project while telemetry attributes the request to another, so
	// reject it, exactly as NewProjectDepsFromBearer does on the bearer path.
	token := *res.Token
	if token.Owner.ID != projectID {
		return nil, svcerrors.WrapWithStatusCode(
			errors.Errorf("exchanged token owner project ID %d does not match the requested project ID %d", token.Owner.ID, projectID),
			http.StatusForbidden,
		)
	}

	// Mirror the telemetry the legacy verify path sets, so programmatic-token
	// requests get the same project/token attributes in traces.
	ctx = setProjectScopeTelemetry(ctx, token)

	return newProjectScope(ctx, prjScp, token, opts...)
}

// NewProjectDepsFromBearer builds a ProjectScope from a bearer token and an explicit
// project ID, without the auth-bridge exchange used by ExchangeProgrammaticToken.
//
// The bearer is verified via the Storage API tokens/verify endpoint, called with the
// bearer itself (sent as the Authorization header by the SDK) and the X-KBC-ProjectId
// header. The returned authorized API then sends both headers on every request,
// including the requests to the other services the SDK knows (queue, scheduler, ...):
// the SDK sets Authorization from the "Bearer " token value, and the project header is
// a client-level header applied to every request the client sends.
//
// The master-token requirement is read from the verified token detail, exactly as in
// NewProjectDeps. The verified token detail must belong to the requested project
// (token.Owner.ID == projectID); a mismatch is rejected, so the project ID, project
// name, organization, and telemetry can never diverge. The exchange path stays
// available for the steps of M2.5-14.
func NewProjectDepsFromBearer(
	ctx context.Context,
	prjScp projectScopeDeps,
	bearerToken string,
	projectID int,
	opts ...ProjectScopeOption,
) (v ProjectScope, err error) {
	ctx, span := prjScp.Telemetry().Tracer().Start(ctx, "keboola.go.common.dependencies.NewProjectDepsFromBearer")
	defer span.End(&err)

	// Input-validation failures are client errors: wrap them with 400 so they are
	// not logged at Error level / alerted on as upstream 5xx failures.
	if projectID <= 0 {
		return nil, svcerrors.WrapWithStatusCode(
			errors.Errorf("invalid project ID %d: must be a positive integer", projectID),
			http.StatusBadRequest,
		)
	}
	bearer := ensureBearerPrefix(bearerToken)
	if bearer == "" {
		return nil, svcerrors.WrapWithStatusCode(
			errors.New("bearer token must not be empty"),
			http.StatusBadRequest,
		)
	}

	// Verify the bearer via tokens/verify, with the target project named in the header.
	httpClient := prjScp.HTTPClient().WithHeader(middleware.ProjectIDHeader, strconv.Itoa(projectID))
	publicAPI := keboola.NewPublicAPIFromIndex(
		prjScp.StorageAPIHost(),
		prjScp.KeboolaPublicAPI().Index(),
		keboola.WithClient(&httpClient),
	)
	token, err := publicAPI.VerifyTokenRequest(bearer).Send(ctx)
	if err != nil {
		return nil, err
	}

	// tokens/verify called with the X-KBC-ProjectId header must return the token
	// detail for the requested project (token.Owner.ID == projectID). A mismatch
	// would make the scope act in one project while telemetry attributes the
	// request to another, so reject it instead of building the scope.
	if token.Owner.ID != projectID {
		return nil, svcerrors.WrapWithStatusCode(
			errors.Errorf("verified token owner project ID %d does not match the requested project ID %d", token.Owner.ID, projectID),
			http.StatusForbidden,
		)
	}

	ctx = setProjectScopeTelemetry(ctx, *token)

	prjScp.Logger().Debugf(ctx, "Bearer token is valid.")

	return newBearerProjectScope(publicAPI, *token, bearer, opts...)
}

// newBearerProjectScope builds the project scope from an already-verified bearer token
// detail and the publicAPI that verified it. The master-token requirement is read from
// the token detail, as today.
func newBearerProjectScope(
	publicAPI *keboola.PublicAPI,
	token keboola.Token,
	bearer string,
	opts ...ProjectScopeOption,
) (*projectScope, error) {
	cfg := newProjectConfig(opts)

	// Require master token
	if err := requireMasterToken(cfg, token); err != nil {
		return nil, err
	}

	// The client-level project header is sent with every request the SDK makes, to every
	// service (Storage, queue, scheduler, ...): publicAPI's client was built with the
	// X-KBC-ProjectId header, and the SDK sends the bearer as the Authorization header on
	// every request. Building the authorized API from the already-built publicAPI avoids
	// a redundant Storage API index reload (GET /v2/storage/?exclude=components) after the
	// token verification.
	api := publicAPI.NewAuthorizedAPI(bearer, 3*time.Minute)

	return newProjectScopeFromToken(token, api), nil
}

// ensureBearerPrefix returns the token with exactly one "Bearer " scheme prefix, as the
// SDK requires to send it as the Authorization header (api_request.go checks the exact
// case-sensitive prefix). A raw token, a header value, and an already-prefixed value all
// normalize to the same result.
func ensureBearerPrefix(token string) string {
	stripped := stripBearerPrefix(token)
	if stripped == "" || strings.EqualFold(stripped, "bearer") {
		return ""
	}
	return "Bearer " + stripped
}

// stripBearerPrefix removes a single optional "Bearer " scheme prefix (case-insensitive)
// and surrounding whitespace from the token value.
func stripBearerPrefix(token string) string {
	token = strings.TrimSpace(token)
	if len(token) >= len("bearer ") && strings.EqualFold(token[:len("bearer ")], "bearer ") {
		return strings.TrimSpace(token[len("bearer "):])
	}
	return token
}

// BearerProjectScopeErrorStatusCode maps a NewProjectDepsFromBearer error to the HTTP
// status a service should return to its caller. Context errors keep their own mapping
// (context.DeadlineExceeded -> 408, context.Canceled -> 499): HTTPCodeFrom checks a
// status wrapper before its context checks, so the wrapper itself must carry the
// context status — never a credential 401 stamped over a request deadline. A
// tokens/verify failure relays its own status when it describes the caller's credential
// or input (400 invalid input, 401 invalid token, 403 no project access, 429
// rate-limited, matching StorageTokenExchangeError.ClientStatusCode()); any other
// non-zero status (upstream 5xx) and any error without an HTTP status (status 0,
// transport failures, misconfiguration) map to 502 Bad Gateway, because they are
// upstream failures, not invalid credentials.
//
// The error itself is checked first — errors.Is(err, ...) and a non-zero
// statusCoder.StatusCode() — so a late cancel or deadline on the request context can
// never override a definitive 401/403/429/400, a project mismatch, or
// MasterTokenRequiredError. Only when the error carries no status of its own does the
// request context decide: the SDK's handleSendError rewrites an in-flight
// context.Canceled to fmt.Errorf("canceled after %s", ...) without %w, so
// errors.Is on the returned error alone can miss it and the cancel would map to 502.
// Falling back to ctx.Err() in that case covers the unwrapped cancel/deadline.
func BearerProjectScopeErrorStatusCode(ctx context.Context, err error) int {
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusRequestTimeout
	}
	if errors.Is(err, context.Canceled) {
		return svcerrors.StatusClientClosedRequest
	}

	var statusCoder interface{ StatusCode() int }
	if errors.As(err, &statusCoder) {
		if status := statusCoder.StatusCode(); status != 0 {
			switch status {
			case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests:
				return status
			default:
				return http.StatusBadGateway
			}
		}
	}

	if ctx != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return http.StatusRequestTimeout
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return svcerrors.StatusClientClosedRequest
		}
	}
	return http.StatusBadGateway
}

// connectionURL turns a bare Storage API host into a resolver base URL with a
// scheme. StorageAPIHost is normalized scheme-less (see strhelper.NormalizeHost),
// so a host without a scheme defaults to https.
func connectionURL(host string) string {
	if strings.HasPrefix(host, "http://") || strings.HasPrefix(host, "https://") {
		return host
	}
	return "https://" + host
}
