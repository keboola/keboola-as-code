package rpc

import (
	"net"
	"testing"
	"time"

	"github.com/keboola/go-opentelemetry/teltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/storage/level/local/diskwriter/network/rpc/pb"
	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
)

// TestNetworkFileServer_ServerSpan uses the tracer provider of the service, because it makes no client span without
// a parent, and the source node sends no trace context. An RPC has a span only if it is a server span.
func TestNetworkFileServer_ServerSpan(t *testing.T) { //nolint:paralleltest // the recorder replaces the global tracer provider
	_, recorder := teltest.NewRecorder(t)

	s := &NetworkFileServer{telemetry: telemetry.NewForTestWithTracerProvider(t, otel.GetTracerProvider())}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.serve(listener)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	// The file is not open, the RPC itself is enough
	_, err = pb.NewNetworkFileClient(conn).Write(t.Context(), &pb.WriteRequest{FileId: 1})
	require.ErrorContains(t, err, "disk writer 1 not found")

	// The server ends the span after the client gets the response
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Len(c, recorder.ByName("pb.NetworkFile/Write"), 1)
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, trace.SpanKindServer, recorder.ByName("pb.NetworkFile/Write")[0].SpanKind())
}
