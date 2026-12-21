package telemetry_test

import (
	"testing"

	telemetry "github.com/keboola/go-opentelemetry"
	"github.com/stretchr/testify/assert"
)

func TestRedactQuery(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, query, want string }{
		{"empty", "", ""},
		{"no secret key", "page=2&q=x", "page=2&q=x"},
		{"secret keys", "code=SECRET1&page=2&api_key=K&Authorization=B", "code=[redacted]&page=2&api_key=[redacted]&Authorization=[redacted]"},
		{"key in brackets", "filter[code]=SECRET1&q=x", "filter[code]=[redacted]&q=x"},
		{"encoded key", "pass%77ord=SECRET1", "pass%77ord=[redacted]"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, telemetry.RedactQuery(tc.query))
		})
	}
}
