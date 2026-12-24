package dependencies

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/netip"
	"slices"
	"strings"

	kbauthz "github.com/keboola/keboola-sdk-go/v2/pkg/keboola/authz"

	"github.com/keboola/keboola-as-code/internal/pkg/encoding/json"
	"github.com/keboola/keboola-as-code/internal/pkg/log"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/config"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// AuthzSubjectCtxKey holds the kbauthz.Subject of an authenticated request.
const AuthzSubjectCtxKey = ctxKey("AuthzSubject")

// newAuthzCheck builds the client of the authorization check. Switched off it calls nothing, and records where the rule
// of the service decided for a project which is past the legacy stage.
func newAuthzCheck(cfg config.Config, logger log.Logger, httpClient *http.Client) (*kbauthz.Client, error) {
	recorder := authzRecorder(logger)
	if !cfg.API.AuthzCheck.Enabled {
		return kbauthz.Disabled(recorder)
	}

	connectionURL := cfg.StorageAPIHost
	if !strings.HasPrefix(connectionURL, "http://") && !strings.HasPrefix(connectionURL, "https://") {
		connectionURL = "https://" + connectionURL
	}

	return kbauthz.NewClient(kbauthz.Config{
		ConnectionURL:           connectionURL,
		ServiceAccountTokenPath: cfg.API.KubernetesTokenPath,
		HTTPClient:              httpClient,
		Timeout:                 cfg.API.AuthzCheck.Timeout,
		ShadowTimeout:           cfg.API.AuthzCheck.ShadowTimeout,
		ShadowConcurrency:       cfg.API.AuthzCheck.ShadowConcurrency,
		Recorder:                recorder,
	})
}

// authzRecorder logs what the check records. A record holds no credential.
func authzRecorder(logger log.Logger) kbauthz.Recorder {
	return kbauthz.RecorderFunc(func(ctx context.Context, c kbauthz.Comparison) {
		logger.Warnf(
			ctx, "authorization check %s: project=%d action=%s rule=%t connection=%t deniedBy=%q error=%v",
			c.Outcome, c.ProjectID, c.Action, c.RuleAllowed, c.ConnectionAllowed, c.DeniedBy, c.Err,
		)
	})
}

// AuthzSubject describes the user of a request for the authorization check.
func AuthzSubject(r *http.Request, projectID int, credential string, trustedProxies []netip.Prefix) kbauthz.Subject {
	// The identity of a workload is never sent.
	if isWorkloadIdentity(credential) {
		credential = ""
	}
	return kbauthz.Subject{
		ProjectID:  projectID,
		Credential: kbauthz.NewCredential(credential),
		ClientIP:   clientIP(r, trustedProxies),
	}
}

// isWorkloadIdentity reports a JWT of a Kubernetes ServiceAccount, with or without the "Bearer " scheme. The signature
// is not checked, the answer only keeps such a value from being sent.
func isWorkloadIdentity(credential string) bool {
	if _, rest, ok := strings.Cut(credential, " "); ok {
		credential = strings.TrimSpace(rest)
	}
	parts := strings.Split(credential, ".")
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return false
	}
	var claims struct {
		Subject string `json:"sub"`
	}
	return json.Decode(payload, &claims) == nil && strings.HasPrefix(claims.Subject, "system:serviceaccount:")
}

// parseTrustedProxies reads the networks of the configuration.
func parseTrustedProxies(cidrs []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(cidrs))
	for _, cidr := range cidrs {
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			return nil, errors.Errorf("invalid trusted proxy network: %w", err)
		}
		prefixes = append(prefixes, prefix)
	}
	return prefixes, nil
}

// clientIP returns the address of the end user as far as the trusted proxies vouch for it: the nearest address in
// X-Forwarded-For which is not a trusted proxy, or the peer itself when it is not one. Empty means unknown. Addresses
// left of an untrusted one are written by the client and are never read.
func clientIP(r *http.Request, trusted []netip.Prefix) string {
	if len(trusted) == 0 {
		return ""
	}
	isTrusted := func(addr netip.Addr) bool {
		return slices.ContainsFunc(trusted, func(p netip.Prefix) bool { return p.Contains(addr) })
	}

	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return ""
	}
	if addr := peer.Addr().Unmap(); !isTrusted(addr) {
		return addr.String()
	}

	var forwarded []string
	for _, header := range r.Header.Values("X-Forwarded-For") {
		forwarded = append(forwarded, strings.Split(header, ",")...)
	}
	for _, entry := range slices.Backward(forwarded) {
		addr, err := netip.ParseAddr(strings.TrimSpace(entry))
		if err != nil {
			return ""
		}
		if addr = addr.Unmap(); !isTrusted(addr) {
			return addr.String()
		}
	}
	return ""
}
