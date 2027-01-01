package recovery

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tgerr"
	"github.com/stretchr/testify/require"
)

func TestRecoveryConcurrentCallsNoRace(t *testing.T) {
	mw := New(context.Background(), func() backoff.BackOff {
		b := backoff.NewConstantBackOff(2 * time.Millisecond)
		return backoff.WithMaxRetries(b, 5)
	})

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var attempts atomic.Int32
			invoke := mw.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
				if attempts.Add(1) <= 2 {
					return io.EOF
				}
				return nil
			}))
			errs <- invoke.Invoke(context.Background(), nil, nil)
		}()
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestRecoveryStopsImmediatelyOnCancel(t *testing.T) {
	rootCtx, cancelRoot := context.WithCancel(context.Background())
	mw := New(rootCtx, func() backoff.BackOff {
		return backoff.NewConstantBackOff(10 * time.Second)
	})

	started := make(chan struct{})
	invoke := mw.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
		select {
		case <-started:
		default:
			close(started)
		}
		return io.EOF
	}))

	done := make(chan error, 1)
	go func() {
		done <- invoke.Invoke(context.Background(), nil, nil)
	}()

	<-started
	cancelRoot()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("recovery did not abort promptly on root context cancellation")
	}
}

func TestRecoverySkipsTelegramBusinessError(t *testing.T) {
	mw := New(context.Background(), func() backoff.BackOff {
		return backoff.NewConstantBackOff(time.Millisecond)
	})

	var calls atomic.Int32
	invoke := mw.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
		calls.Add(1)
		return tgerr.New(400, "FILE_ID_INVALID")
	}))

	err := invoke.Invoke(context.Background(), nil, nil)
	require.Error(t, err)
	require.True(t, tgerr.Is(err, "FILE_ID_INVALID"))
	require.Equal(t, int32(1), calls.Load())
}
