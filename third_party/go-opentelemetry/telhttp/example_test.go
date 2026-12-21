package telhttp_test

import (
	"net/http"

	"github.com/keboola/go-opentelemetry/telhttp"
)

// The examples are compiled, but not run, because they need telemetry.Init and a server.

func ExampleHandler() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.PathValue("id")))
	})

	// The span is named "GET /items/{id}" by the pattern of the mux.
	handler := telhttp.Handler(mux, telhttp.WithExcludedPaths("/health-check"))
	_ = http.ListenAndServe(":8080", handler) //nolint:gosec // example
}

func ExampleHandler_publicEndpoint() {
	// The service takes requests from the internet: a trace id that the caller sends is not trusted. The span is a new
	// root and links to the caller's span.
	handler := telhttp.Handler(http.NotFoundHandler(), telhttp.WithPublicEndpoint())
	_ = http.ListenAndServe(":8080", handler) //nolint:gosec // example
}

func ExampleSetRoute() {
	// A router that is not http.ServeMux knows the route only after the routing.
	handler := telhttp.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		telhttp.SetRoute(r.Context(), "/items/{id}")
		w.WriteHeader(http.StatusNoContent)
	}))
	_ = handler
}

func ExampleTransport() {
	client := &http.Client{Transport: telhttp.Transport(nil)}
	_ = client
}
