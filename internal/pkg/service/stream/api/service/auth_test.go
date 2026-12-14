package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestRequiresStorageTokenExchange pins the exact goa.MethodKey values (as set by the
// generated HTTP server, see gen/http/stream/server/server.go) that select
// ForceAuthBridgeExchange vs pass-through bearer. Every endpoint that touches
// tokenForSink/deleteToken on KeboolaProjectAPI for a Keboola table sink - directly
// or via the source->sink cascade - must be listed here as true.
func TestRequiresStorageTokenExchange(t *testing.T) {
	t.Parallel()

	// All goa.MethodKey values set by the generated stream HTTP server.
	allMethods := []string{
		"AggregationSources",
		"ApiRootIndex",
		"ApiVersionIndex",
		"CreateSink",
		"CreateSource",
		"DeleteSink",
		"DeleteSource",
		"DisableSink",
		"DisableSource",
		"EnableSink",
		"EnableSource",
		"GetSink",
		"GetSinkSettings",
		"GetSource",
		"GetSourceSettings",
		"GetTask",
		"HealthCheck",
		"ListDeletedSinks",
		"ListDeletedSources",
		"ListSinks",
		"ListSinkVersions",
		"ListSources",
		"ListSourceVersions",
		"RollbackSinkVersion",
		"RollbackSourceVersion",
		"RotateSourceSecret",
		"SinkStatisticsClear",
		"SinkStatisticsFiles",
		"SinkStatisticsTotal",
		"SinkVersionDetail",
		"SourceStatisticsClear",
		"SourceVersionDetail",
		"TestSource",
		"UndeleteSink",
		"UndeleteSource",
		"UpdateSink",
		"UpdateSinkSettings",
		"UpdateSource",
		"UpdateSourceSettings",
	}

	// Endpoints that mutate a sink Storage token (tokenForSink/deleteToken),
	// including the source endpoints that cascade to their sinks.
	tokenMutating := []string{
		"CreateSink", "UpdateSink", "DeleteSink",
		"EnableSink", "DisableSink", "UndeleteSink",
		"UpdateSinkSettings", "RollbackSinkVersion",
		"EnableSource", "DisableSource", "DeleteSource", "UndeleteSource",
	}

	expected := make(map[string]bool, len(allMethods))
	for _, m := range allMethods {
		expected[m] = false
	}
	for _, m := range tokenMutating {
		expected[m] = true
	}

	for _, m := range allMethods {
		assert.Equal(t, expected[m], requiresStorageTokenExchange(m), "method %s", m)
	}

	// Unknown/empty methods must never select the exchange.
	assert.False(t, requiresStorageTokenExchange(""))
	assert.False(t, requiresStorageTokenExchange("UnknownMethod"))
}
