package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json" //nolint:depguard // the wrapper takes a stack trace of every failure, which any caller could cause
	"net/http"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/ctxattr"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/strhelper"
)

const (
	// workloadRefusedCode is the error code of a refused Kubernetes workload token. API clients branch on it.
	workloadRefusedCode = "auth.podIdentityRefused"
	// serviceAccountSubjectPrefix starts the subject of a Kubernetes ServiceAccount token.
	serviceAccountSubjectPrefix = "system:serviceaccount:"
	authorizationHeader         = "Authorization"
	// shortestClaimsLength is the length of the smallest encoding of claims whose subject names a ServiceAccount. A
	// shorter part is not decoded, so that a header of many short parts stays cheap.
	shortestClaimsLength = ((len(`{"sub":""}`)+len(serviceAccountSubjectPrefix))*8 + 5) / 6
	// The line of a refused request names its client. Both values are cut, as the caller writes them.
	loggedPathLength  = 200
	loggedAgentLength = 200
)

type workloadRefusedError struct{}

func (workloadRefusedError) Error() string {
	return "the service does not accept Kubernetes workload tokens"
}

func (workloadRefusedError) ErrorName() string { return workloadRefusedCode }

func (workloadRefusedError) ErrorUserMessage() string {
	return "The service does not accept Kubernetes workload tokens."
}

func (workloadRefusedError) StatusCode() int { return http.StatusForbidden }

// refusedRequest describes a refused request for its log line: the request skips the access log. No header value but
// the user agent is taken, and no query. The path is taken for the routes of the API only, which hold no secret: a
// request meant for the address of a source may come here by mistake, and its path holds the secret of that source.
func refusedRequest(req *http.Request) []attribute.KeyValue {
	path := "(not an API path)"
	if strings.HasPrefix(req.URL.Path, "/v1/") {
		path = req.URL.Path
	}
	return []attribute.KeyValue{
		attribute.String("http.method", req.Method),
		attribute.String("http.path", log.Sanitize(strhelper.Truncate(path, loggedPathLength, "…"))),
		attribute.String("http.client.agent", log.Sanitize(strhelper.Truncate(req.UserAgent(), loggedAgentLength, "…"))),
	}
}

// refuseWorkloadTokens ends a request whose credential is a Kubernetes ServiceAccount token. It runs before anything
// reads the credential headers.
// A ServiceAccount token in Authorization beside a storage token is not the credential of the request: it is removed, so
// that nothing reads it, the test of a source included. A public route reads no credential and refuses none.
func refuseWorkloadTokens(logger log.Logger) middleware.Middleware {
	errorWriter := httpserver.NewErrorWriter(logger, ErrorNamePrefix, ExceptionIDPrefix)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if !isPublicRoute(req.URL.Path) {
				if err := checkCredentialHeaders(req.Header); err != nil {
					w.Header().Set("Content-Type", "application/json")
					errorWriter.WriteWithStatusCode(ctxattr.ContextWith(req.Context(), refusedRequest(req)...), w, err)
					return
				}
			}
			dropWorkloadCredentials(req.Header)
			next.ServeHTTP(w, req)
		})
	}
}

// isPublicRoute reports the routes of the API design which have no security: the root, the version index, the health
// check and the documentation.
func isPublicRoute(path string) bool {
	switch strings.TrimSuffix(path, "/") {
	case "", "/health-check", "/v1", "/v1/documentation":
		return true
	default:
		return strings.HasPrefix(path, "/v1/documentation/")
	}
}

// dropWorkloadCredentials removes a credential header which holds a ServiceAccount token. The middlewares which follow
// move a bearer into the storage token header and verify it on every route, and the test of a source reads the headers.
func dropWorkloadCredentials(header http.Header) {
	for _, name := range []string{StorageTokenHeader, authorizationHeader} {
		if holdsWorkloadToken(header.Values(name)) {
			header.Del(name)
		}
	}
}

func holdsWorkloadToken(values []string) bool {
	for _, value := range values {
		if slices.ContainsFunc(strings.Fields(value), isWorkloadToken) {
			return true
		}
	}
	return false
}

func checkCredentialHeaders(header http.Header) error {
	storageValues := header.Values(StorageTokenHeader)
	// Authorization is read only when there is no storage token.
	credentials := storageValues
	if strings.TrimSpace(header.Get(StorageTokenHeader)) == "" {
		credentials = append(slices.Clone(storageValues), header.Values(authorizationHeader)...)
	}
	if holdsWorkloadToken(credentials) {
		return workloadRefusedError{}
	}
	return nil
}

// isWorkloadToken reports whether the value holds a Kubernetes ServiceAccount token: a JWT whose subject names a
// ServiceAccount, alone or next to other parts joined by dots or commas. The signature is not checked, such a token is
// refused whether it is valid or not.
func isWorkloadToken(value string) bool {
	parts := strings.Split(strings.ReplaceAll(value, ",", "."), ".")
	// A token is three neighbouring parts, the claims are the middle one.
	for i := 1; i+1 < len(parts); i++ {
		// A JWT has no padding, a value which has it is the same token all the same.
		part := strings.TrimRight(strings.TrimSpace(parts[i]), "=")
		if len(part) >= shortestClaimsLength && isServiceAccountClaims(part) {
			return true
		}
	}
	return false
}

func isServiceAccountClaims(part string) bool {
	payload, err := base64.RawURLEncoding.DecodeString(part)
	// Anyone can send a header of many parts: what cannot be claims is dropped before it is parsed.
	if err != nil || !bytes.HasPrefix(bytes.TrimSpace(payload), []byte("{")) {
		return false
	}
	var claims struct {
		Subject string `json:"sub"`
	}
	return json.Unmarshal(payload, &claims) == nil && strings.HasPrefix(claims.Subject, serviceAccountSubjectPrefix)
}
