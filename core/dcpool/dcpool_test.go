package dcpool

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/tg"
	"github.com/stretchr/testify/require"
)

func TestPoolCloseIdempotentAndClearsMaps(t *testing.T) {
	var closed atomic.Int32
	p := NewPool(nil, 2).(*pool)
	p.invokers[5] = tg.Invoker(nil)
	p.closes[5] = func() error {
		closed.Add(1)
		return nil
	}
	p.fileInvokers[5] = tg.Invoker(nil)
	p.fileCloses[5] = func() error {
		closed.Add(1)
		return nil
	}

	require.NoError(t, p.Close())
	require.NoError(t, p.Close())
	require.Equal(t, int32(2), closed.Load())
	require.Empty(t, p.invokers)
	require.Empty(t, p.closes)
	require.Empty(t, p.fileInvokers)
	require.Empty(t, p.fileCloses)
}

func TestPoolResetDCCooldownAndTrackedClose(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()

	p := NewPool(nil, 4).(*pool)
	p.resetCooldown = 40 * time.Millisecond

	var (
		closedCount atomic.Int32
		closeGate   = make(chan struct{})
	)
	p.invokers[5] = tg.Invoker(nil)
	p.closes[5] = func() error {
		<-closeGate
		closedCount.Add(1)
		return nil
	}
	p.fileInvokers[5] = tg.Invoker(nil)
	p.fileCloses[5] = func() error {
		<-closeGate
		closedCount.Add(1)
		return nil
	}

	// 并发 ResetDC 在冷却窗口内只能触发一次摘除与关闭。
	var (
		wg         sync.WaitGroup
		resetCount atomic.Int32
	)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if p.ResetDC(5) {
				resetCount.Add(1)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), resetCount.Load())

	p.mu.Lock()
	require.Empty(t, p.invokers)
	require.Empty(t, p.fileInvokers)
	p.mu.Unlock()

	// 冷却窗口内即使重新缓存了池也不重复重置。
	p.mu.Lock()
	p.fileInvokers[5] = tg.Invoker(nil)
	p.fileCloses[5] = func() error { closedCount.Add(1); return nil }
	p.mu.Unlock()
	require.False(t, p.ResetDC(5))

	// 冷却期结束后允许再次重置。
	time.Sleep(50 * time.Millisecond)
	require.True(t, p.ResetDC(5))

	close(closeGate)
	require.NoError(t, p.Close())
	require.Equal(t, int32(3), closedCount.Load())

	require.Eventually(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 20*time.Millisecond, "dcpool.ResetDC leaked goroutines")
}
