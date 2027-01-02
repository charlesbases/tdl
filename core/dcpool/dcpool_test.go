package dcpool

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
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

type stubCloseInvoker struct {
	id     int
	closed atomic.Int32
}

func (s *stubCloseInvoker) Invoke(context.Context, bin.Encoder, bin.Decoder) error { return nil }
func (s *stubCloseInvoker) Close() error {
	s.closed.Add(1)
	return nil
}

func TestPoolSingleflightDeduplicatesConcurrentDialAndRespectsFilePoolSize(t *testing.T) {
	p := New(nil, Options{Size: 16, FileSize: 8}).(*pool)

	var (
		dialCalls atomic.Int32
		seenSize  atomic.Int64
		gate      = make(chan struct{})
		started   = make(chan struct{}, 1)
		created   = &stubCloseInvoker{id: 1}
	)
	p.dialFn = func(_ context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
		dialCalls.Add(1)
		seenSize.Store(size)
		select {
		case started <- struct{}{}:
		default:
		}
		<-gate
		return created, nil
	}

	// 启动一个会提前取消的调用方和 7 个正常并发调用方，验证：
	// 1) 仅触发 1 次底层建连；2) 文件池大小不受旧硬编码上限 4 截断；3) 单调用方取消不影响同 DC 其他等待方。
	cancelCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	results := make([]tg.Invoker, 7)

	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = p.getOrCreateInvoker(cancelCtx, 4, true)
	}()

	<-started
	for i := range results {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = p.getOrCreateInvoker(context.Background(), 4, true)
		}(i)
	}

	time.Sleep(20 * time.Millisecond)
	cancel()
	close(gate)
	wg.Wait()

	require.Equal(t, int32(1), dialCalls.Load())
	require.Equal(t, int64(8), seenSize.Load())
	for _, inv := range results {
		require.NotNil(t, inv)
		require.Equal(t, created, inv)
	}
	require.NoError(t, p.Close())
	require.Equal(t, int32(1), created.closed.Load())
}

func TestPoolResetFileDCLeavesMetadataIntactAndBlocksStaleDial(t *testing.T) {
	p := New(nil, Options{Size: 8, FileSize: 4}).(*pool)
	p.resetCooldown = 10 * time.Millisecond

	metaInv := &stubCloseInvoker{id: 10}
	p.invokers[4] = metaInv
	p.closes[4] = metaInv.Close

	staleDialStarted := make(chan struct{})
	releaseStaleDial := make(chan struct{})
	staleInv := &stubCloseInvoker{id: 11}
	freshInv := &stubCloseInvoker{id: 12}

	var dialSeq atomic.Int32
	p.dialFn = func(_ context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
		if dialSeq.Add(1) == 1 {
			close(staleDialStarted)
			<-releaseStaleDial
			return staleInv, nil
		}
		return freshInv, nil
	}

	// 启动一轮正在建连的旧文件池，期间触发 ResetFileDC(4)：
	// 1) 同 DC 元数据池必须完好无损；2) 旧建连完成后被立即关闭，不得污染缓存。
	done := make(chan tg.Invoker, 1)
	go func() {
		done <- p.getOrCreateInvoker(context.Background(), 4, true)
	}()

	<-staleDialStarted
	require.True(t, p.ResetFileDC(4))
	close(releaseStaleDial)
	<-done

	require.Equal(t, int32(1), staleInv.closed.Load(), "stale dial must be closed when generation advanced")
	require.Equal(t, int32(0), metaInv.closed.Load(), "ResetFileDC must not close metadata pool")

	p.mu.Lock()
	_, hasFile := p.fileInvokers[4]
	_, hasMeta := p.invokers[4]
	p.mu.Unlock()
	require.False(t, hasFile, "stale dial must not populate file cache")
	require.True(t, hasMeta, "metadata pool must stay cached")

	// 随后发起的新请求走新世代建连并写入缓存。
	got := p.getOrCreateInvoker(context.Background(), 4, true)
	require.Equal(t, freshInv, got)

	require.NoError(t, p.Close())
	require.Equal(t, int32(1), metaInv.closed.Load())
	require.Equal(t, int32(1), freshInv.closed.Load())
}
