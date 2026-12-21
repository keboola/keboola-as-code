package telemetry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShutdownContext_NoDeadline_IsBoundedTo5Seconds(t *testing.T) {
	t.Parallel()

	ctx, cancel := shutdownContext(t.Context())
	defer cancel()

	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	assert.WithinDuration(t, time.Now().Add(5*time.Second), deadline, time.Second)
}

func TestShutdownContext_KeepsDeadlineOfCaller(t *testing.T) {
	t.Parallel()

	callerDeadline := time.Now().Add(30 * time.Second)
	parent, cancelParent := context.WithDeadlineCause(t.Context(), callerDeadline, errors.New("test"))
	defer cancelParent()

	ctx, cancel := shutdownContext(parent)
	defer cancel()

	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	assert.Equal(t, callerDeadline, deadline)
}

func TestShutdownContext_DeadlineInThePast_IsBoundedTo5Seconds(t *testing.T) {
	t.Parallel()

	parent, cancelParent := context.WithDeadlineCause(t.Context(), time.Now().Add(-time.Second), errors.New("test"))
	defer cancelParent()

	ctx, cancel := shutdownContext(parent)
	defer cancel()

	require.NoError(t, ctx.Err())
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	assert.WithinDuration(t, time.Now().Add(5*time.Second), deadline, time.Second)
}

func TestShutdownContext_IgnoresCancellationOfCaller(t *testing.T) {
	t.Parallel()

	parent, cancelParent := context.WithCancelCause(t.Context())
	cancelParent(errors.New("test"))

	ctx, cancel := shutdownContext(parent)
	defer cancel()

	assert.NoError(t, ctx.Err())
}
