package retry

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tgerr"
	"github.com/stretchr/testify/require"
)

func TestRetryConnectionLayerInvalid(t *testing.T) {
	mw := New(4)
	var calls atomic.Int32

	invoke := mw.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
		switch calls.Add(1) {
		case 1:
			return tgerr.New(400, "CONNECTION_LAYER_INVALID")
		case 2:
			return tgerr.New(400, "CONNECTION_NOT_INITED")
		default:
			return nil
		}
	}))

	require.NoError(t, invoke.Invoke(context.Background(), nil, nil))
	require.Equal(t, int32(3), calls.Load())
}

func TestRetryExhaustedPreservesUnderlyingError(t *testing.T) {
	mw := New(2)
	var calls atomic.Int32

	invoke := mw.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
		calls.Add(1)
		return tgerr.New(400, "CONNECTION_LAYER_INVALID")
	}))

	err := invoke.Invoke(context.Background(), nil, nil)
	require.Error(t, err)
	require.True(t, tgerr.Is(err, "CONNECTION_LAYER_INVALID"))
	require.Equal(t, int32(2), calls.Load())
}

func TestRetryRespectsContextCancel(t *testing.T) {
	mw := New(5)
	ctx, cancel := context.WithCancel(context.Background())

	var calls atomic.Int32
	invoke := mw.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
		if calls.Add(1) == 1 {
			cancel()
		}
		return tgerr.New(400, "CONNECTION_LAYER_INVALID")
	}))

	start := time.Now()
	err := invoke.Invoke(ctx, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), 150*time.Millisecond)
	require.Equal(t, int32(1), calls.Load())
}
