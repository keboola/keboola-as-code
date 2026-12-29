package telemetry_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"

	"github.com/keboola/keboola-as-code/internal/pkg/telemetry"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

func TestErrorAttrs(t *testing.T) {
	t.Parallel()

	attrs := map[attribute.Key]string{}
	for _, attr := range telemetry.ErrorAttrs(newErrorInHelper()) {
		attrs[attr.Key] = attr.Value.AsString()
	}

	assert.Equal(t, "some error", attrs["exception.message"])
	assert.Equal(t, "some error", attrs["error"])
	assert.NotEmpty(t, attrs["exception.type"])
	assert.Equal(t, attrs["exception.type"], attrs["error.type"])
	assert.Contains(t, attrs["error.stack"], "newErrorInHelper")
}

func TestErrorAttrs_WithoutStack(t *testing.T) {
	t.Parallel()

	attrs := map[attribute.Key]string{}
	for _, attr := range telemetry.ErrorAttrs(plainError{}) {
		attrs[attr.Key] = attr.Value.AsString()
	}

	assert.Equal(t, "plain", attrs["error"])
	assert.Equal(t, "github.com/keboola/keboola-as-code/internal/pkg/telemetry_test.plainError", attrs["error.type"])
	assert.Contains(t, attrs["error.stack"], "TestErrorAttrs_WithoutStack")
	assert.NotContains(t, attrs, attribute.Key("error.details"))
}

// newErrorInHelper is not in the stack of the ErrorAttrs caller, only in the stack of the error.
func newErrorInHelper() error { return errors.New("some error") }

type plainError struct{}

func (plainError) Error() string { return "plain" }
