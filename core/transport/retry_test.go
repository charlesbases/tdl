package transport

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/stretchr/testify/require"

	"github.com/iyear/tdl/core/util/tutil"
)

func TestTransportErrorClassificationAndBackoff(t *testing.T) {
	dc, ok := FileMigrateDC(tgerr.New(303, "FILE_MIGRATE_5"))
	require.True(t, ok)
	require.Equal(t, 5, dc)

	require.True(t, IsFileReferenceError(tgerr.New(400, "FILE_REFERENCE_EXPIRED")))
	require.False(t, IsFileReferenceError(tgerr.New(400, "FILE_ID_INVALID")))

	require.True(t, ShouldResetDC(context.DeadlineExceeded, 1))
	require.False(t, ShouldResetDC(io.EOF, 1))
	require.True(t, ShouldResetDC(io.EOF, 2))
	require.True(t, ShouldResetDC(tgerr.New(400, "CONNECTION_LAYER_INVALID"), 2))

	require.True(t, IsPermanentRPCError(tutil.ErrMessageDeleted))
	require.True(t, IsPermanentRPCError(tgerr.New(400, "FILE_ID_INVALID")))
	require.False(t, IsPermanentRPCError(tgerr.New(400, "CONNECTION_LAYER_INVALID")))
	require.False(t, IsPermanentRPCError(io.EOF))

	require.True(t, IsTransientMetadataError(io.EOF))
	require.True(t, IsTransientMetadataError(errors.New("dial proxy timeout")))
	require.False(t, IsTransientMetadataError(tutil.ErrMessageDeleted))
	require.False(t, IsTransientMetadataError(errors.New("invalid message link")))

	require.Equal(t, 12*time.Second, BackoffDelay(tgerr.New(420, "FLOOD_WAIT_12"), 1, time.Second, 30*time.Second))
	require.Equal(t, time.Second, BackoffDelay(io.EOF, 1, time.Second, 30*time.Second))
	require.Equal(t, 4*time.Second, BackoffDelay(io.EOF, 3, time.Second, 30*time.Second))
	require.Equal(t, 30*time.Second, BackoffDelay(io.EOF, 10, time.Second, 30*time.Second))
}
