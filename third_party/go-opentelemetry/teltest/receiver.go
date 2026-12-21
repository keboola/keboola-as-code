package teltest

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	collectormetrics "go.opentelemetry.io/proto/slim/otlp/collector/metrics/v1"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	metricsv1 "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	tracev1 "go.opentelemetry.io/proto/slim/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// Receiver is an OTLP/HTTP collector for a test. It decodes what the exporters send. Use it to test a process or a
// handler with the real exporters, as the collector would see them.
type Receiver struct {
	server *httptest.Server

	mu      sync.Mutex
	spans   []*tracev1.Span
	metrics []*metricsv1.Metric
}

// NewReceiver starts a receiver that is stopped when the test ends.
func NewReceiver(tb testing.TB) *Receiver {
	tb.Helper()

	r := &Receiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", func(w http.ResponseWriter, req *http.Request) {
		handle(w, req, &collectortrace.ExportTraceServiceRequest{}, &collectortrace.ExportTraceServiceResponse{},
			func(request *collectortrace.ExportTraceServiceRequest) {
				r.mu.Lock()
				defer r.mu.Unlock()
				for _, resource := range request.GetResourceSpans() {
					for _, scope := range resource.GetScopeSpans() {
						r.spans = append(r.spans, scope.GetSpans()...)
					}
				}
			})
	})
	mux.HandleFunc("POST /v1/metrics", func(w http.ResponseWriter, req *http.Request) {
		handle(w, req, &collectormetrics.ExportMetricsServiceRequest{}, &collectormetrics.ExportMetricsServiceResponse{},
			func(request *collectormetrics.ExportMetricsServiceRequest) {
				r.mu.Lock()
				defer r.mu.Unlock()
				for _, resource := range request.GetResourceMetrics() {
					for _, scope := range resource.GetScopeMetrics() {
						r.metrics = append(r.metrics, scope.GetMetrics()...)
					}
				}
			})
	})
	r.server = httptest.NewServer(mux)
	tb.Cleanup(r.server.Close)

	return r
}

func handle[Req, Resp proto.Message](
	w http.ResponseWriter,
	req *http.Request,
	request Req,
	response Resp,
	collect func(Req),
) {
	body := req.Body
	if req.Header.Get("Content-Encoding") == "gzip" {
		reader, err := gzip.NewReader(req.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer reader.Close()
		body = reader
	}
	data, err := io.ReadAll(body)
	if err == nil {
		err = proto.Unmarshal(data, request)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	collect(request)

	out, err := proto.Marshal(response)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(out)
}

// Env returns the environment variables that point telemetry.Init to the receiver, as NAME=value entries. They also
// reset the sampler, the propagators and the redaction to the defaults, and set the endpoint of each signal, so that
// the variables of the test process do not send the telemetry elsewhere. Use them for the process under test, or give
// each one to t.Setenv.
func (r *Receiver) Env() []string {
	return []string{
		"OTEL_SDK_DISABLED=false",
		"OTEL_METRICS_EXPORTER=otlp",
		"OTEL_TRACES_SAMPLER=",
		"OTEL_PROPAGATORS=",
		"KBC_OTEL_REDACTION=",
		"OTEL_EXPORTER_OTLP_ENDPOINT=" + r.server.URL,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=" + r.server.URL + "/v1/traces",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=" + r.server.URL + "/v1/metrics",
	}
}

// Spans returns the spans received so far. The exporters send the spans of a batch, and the metrics, when the
// telemetry is shut down.
func (r *Receiver) Spans() []*tracev1.Span {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]*tracev1.Span(nil), r.spans...)
}

// Metrics returns the metrics received so far.
func (r *Receiver) Metrics() []*metricsv1.Metric {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]*metricsv1.Metric(nil), r.metrics...)
}
