// Package transport provides HTTP transport for the reverse HTTP proxy.
package transport

import (
	"net/http"
	"time"

	"github.com/keboola/go-opentelemetry/telhttp"
)

// TLSHandshakeTimeout specifies the default timeout of TLS handshake.
const TLSHandshakeTimeout = 5 * time.Second

// MaxIdleConnections specifies the default maximum number of open connections at all.
const MaxIdleConnections = 128

// MaxConnectionsPerHost specifies the default maximum number of open connections to a host.
const MaxConnectionsPerHost = 32

// HTTP2ReadIdleTimeout is the timeout after which a health check using ping frame will be carried out.
const HTTP2ReadIdleTimeout = 2 * time.Second

// HTTP2PingTimeout is the timeout after which the connection will be closed  if a response to Ping is not received.
const HTTP2PingTimeout = 2 * time.Second

// HTTP2WriteByteTimeout is the timeout after which the connection will be closed no data can be written to it.
const HTTP2WriteByteTimeout = 15 * time.Second

// New creates new http transport intended to be used with NewSingleHostReverseProxy.
func New(responseHeaderTimeout time.Duration) (http.RoundTripper, error) {
	dialer := newDialer()

	httpTransport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true, // HTTP2 is preferred.
		DisableKeepAlives:     false,
		TLSHandshakeTimeout:   TLSHandshakeTimeout,
		ResponseHeaderTimeout: responseHeaderTimeout,
		MaxIdleConns:          MaxIdleConnections,
		MaxConnsPerHost:       MaxConnectionsPerHost,
		MaxIdleConnsPerHost:   MaxConnectionsPerHost,
		HTTP2: &http.HTTP2Config{
			SendPingTimeout:  HTTP2ReadIdleTimeout,
			PingTimeout:      HTTP2PingTimeout,
			WriteByteTimeout: HTTP2WriteByteTimeout,
		},
	}

	// Wrap the transport with telemetry
	return telhttp.Transport(spanAttributes{base: httpTransport}), nil
}
