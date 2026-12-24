package api

import (
	"encoding/base64"
	"net/http"
	"slices"
	"strings"

	"github.com/keboola/keboola-as-code/internal/pkg/encoding/json"
	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver"
	"github.com/keboola/keboola-as-code/internal/pkg/service/common/httpserver/middleware"
)

const (
	// workloadRefusedCode is the error code of a refused Kubernetes workload token. API clients branch on it.
	workloadRefusedCode = "auth.podIdentityRefused"
	// serviceAccountSubjectPrefix starts the subject of a Kubernetes ServiceAccount token.
	serviceAccountSubjectPrefix = "system:serviceaccount:"
	authorizationHeader         = "Authorization"
	bearerScheme                = "Bearer"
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

type malformedStorageTokenError struct{}

func (malformedStorageTokenError) Error() string { return "invalid storage API token" }

func (malformedStorageTokenError) ErrorName() string { return "invalidStorageApiToken" }

func (malformedStorageTokenError) StatusCode() int { return http.StatusUnauthorized }

// refuseWorkloadTokens ends a request whose credential is a Kubernetes ServiceAccount token, and one whose storage
// token header is neither one value nor "Bearer <value>". It runs before anything reads the credential headers.
// A ServiceAccount token in Authorization beside a storage token is not the credential of the request and is ignored.
func refuseWorkloadTokens(logger log.Logger) middleware.Middleware {
	errorWriter := httpserver.NewErrorWriter(logger, ErrorNamePrefix, ExceptionIDPrefix)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if err := checkCredentialHeaders(req.Header); err != nil {
				w.Header().Set("Content-Type", "application/json")
				errorWriter.WriteWithStatusCode(req.Context(), w, err)
				return
			}
			next.ServeHTTP(w, req)
		})
	}
}

func checkCredentialHeaders(header http.Header) error {
	storageValues := header.Values(StorageTokenHeader)
	// Authorization is read only when there is no storage token.
	credentials := storageValues
	if strings.TrimSpace(header.Get(StorageTokenHeader)) == "" {
		credentials = append(slices.Clone(storageValues), header.Values(authorizationHeader)...)
	}
	for _, value := range credentials {
		for _, field := range strings.Fields(value) {
			if isWorkloadToken(field) {
				return workloadRefusedError{}
			}
		}
	}
	for _, value := range storageValues {
		fields := strings.Fields(value)
		if len(fields) > 2 || (len(fields) == 2 && !strings.EqualFold(fields[0], bearerScheme)) {
			return malformedStorageTokenError{}
		}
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
		if isServiceAccountClaims(strings.TrimSpace(parts[i])) {
			return true
		}
	}
	return false
}

func isServiceAccountClaims(part string) bool {
	payload, err := base64.RawURLEncoding.DecodeString(part)
	if err != nil {
		return false
	}
	var claims struct {
		Subject string `json:"sub"`
	}
	return json.Decode(payload, &claims) == nil && strings.HasPrefix(claims.Subject, serviceAccountSubjectPrefix)
}
