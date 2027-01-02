package downloader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/stretchr/testify/require"

	"github.com/iyear/tdl/core/dcpool"
)

type stubPool struct {
	dcpool.Pool
	clients map[int]*tg.Client
	mu      sync.Mutex
	calls   map[int]int
	resets  map[int]int
	onReset func(dc int) bool
}

func newStubPool(dc int, invoker tg.Invoker) *stubPool {
	return &stubPool{
		clients: map[int]*tg.Client{dc: tg.NewClient(invoker)},
		calls:   make(map[int]int),
		resets:  make(map[int]int),
	}
}

func (p *stubPool) FileClient(_ context.Context, dc int) *tg.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls[dc]++
	return p.clients[dc]
}

func (p *stubPool) FileTakeout(ctx context.Context, dc int) *tg.Client {
	return p.FileClient(ctx, dc)
}

func (p *stubPool) ResetDC(dc int) bool {
	p.mu.Lock()
	if p.resets == nil {
		p.resets = make(map[int]int)
	}
	p.resets[dc]++
	fn := p.onReset
	p.mu.Unlock()
	if fn != nil {
		return fn(dc)
	}
	return false
}

func (p *stubPool) ResetFileDC(dc int) bool {
	return p.ResetDC(dc)
}

func (p *stubPool) ResetMetadataDC(dc int) bool {
	return p.ResetDC(dc)
}

func (p *stubPool) ResetDefault() bool {
	return p.ResetDC(0)
}

type stubInvoker func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error)

func (f stubInvoker) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	req, ok := input.(*tg.UploadGetFileRequest)
	if !ok {
		return fmt.Errorf("unexpected RPC %T", input)
	}
	res, err := f(ctx, req)
	if err != nil {
		return err
	}
	box, ok := output.(*tg.UploadFileBox)
	if !ok {
		return fmt.Errorf("unexpected output decoder %T", output)
	}
	box.File = res
	return nil
}

type memWriterAt struct {
	mu  sync.Mutex
	buf []byte
}

func newMemWriterAt(size int) *memWriterAt {
	return &memWriterAt{buf: make([]byte, size)}
}

func (m *memWriterAt) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	end := int(off) + len(p)
	if end > len(m.buf) {
		grown := make([]byte, end)
		copy(grown, m.buf)
		m.buf = grown
	}
	copy(m.buf[off:], p)
	return len(p), nil
}

type stubElem struct {
	mu      sync.RWMutex
	loc     tg.InputFileLocationClass
	size    int64
	dc      int
	to      io.WriterAt
	refresh func(ctx context.Context) error
}

func (e *stubElem) File() File      { return e }
func (e *stubElem) To() io.WriterAt { return e.to }
func (e *stubElem) AsTakeout() bool { return false }
func (e *stubElem) Size() int64     { return e.size }
func (e *stubElem) DC() int         { return e.dc }
func (e *stubElem) Location() tg.InputFileLocationClass {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.loc
}

func (e *stubElem) Refresh(ctx context.Context) error {
	if e.refresh == nil {
		return errCannotRefresh
	}
	return e.refresh(ctx)
}

type sliceIter struct {
	elems []Elem
	idx   int
}

func (it *sliceIter) Next(ctx context.Context) bool {
	if ctx.Err() != nil || it.idx >= len(it.elems) {
		return false
	}
	it.idx++
	return true
}

func (it *sliceIter) Value() Elem { return it.elems[it.idx-1] }
func (it *sliceIter) Err() error  { return nil }

type recordProgress struct {
	mu      sync.Mutex
	added   int
	doneErr error
	doneCnt int
	retries []RetryState
}

func (p *recordProgress) OnAdd(Elem)                     { p.mu.Lock(); p.added++; p.mu.Unlock() }
func (p *recordProgress) OnDownload(Elem, ProgressState) {}
func (p *recordProgress) OnDone(_ Elem, err error) {
	p.mu.Lock()
	p.doneErr = err
	p.doneCnt++
	p.mu.Unlock()
}

func (p *recordProgress) OnRetry(_ Elem, state RetryState) {
	p.mu.Lock()
	p.retries = append(p.retries, state)
	p.mu.Unlock()
}

func makePayload(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*31 + 17) & 0xff)
	}
	return out
}

func TestDownloadTransientRetriesPreserveCompletedChunks(t *testing.T) {
	const partSize = 4096
	payload := makePayload(partSize*8 + 1234)
	dst := newMemWriterAt(len(payload))

	var (
		mu       sync.Mutex
		reqCount = make(map[int64]int)
	)

	invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		mu.Lock()
		reqCount[req.Offset]++
		n := reqCount[req.Offset]
		mu.Unlock()

		// 模拟不同分片分别遇到 CONNECTION_LAYER_INVALID、单分片超时与 EOF。
		if req.Offset == 2*partSize && n <= 2 {
			return nil, tgerr.New(400, "CONNECTION_LAYER_INVALID")
		}
		if req.Offset == 4*partSize && n == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if req.Offset == 6*partSize && n == 1 {
			return nil, io.EOF
		}

		end := min(int(req.Offset)+req.Limit, len(payload))
		chunk := append([]byte(nil), payload[req.Offset:end]...)
		return &tg.UploadFile{Bytes: chunk}, nil
	})

	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 1, FileReference: []byte("ref1")},
		size: int64(len(payload)),
		dc:   5,
		to:   dst,
	}
	prog := &recordProgress{}

	dl := New(Options{
		Pool:         newStubPool(5, invoker),
		Threads:      4,
		Iter:         &sliceIter{elems: []Elem{elem}},
		Progress:     prog,
		PartSize:     partSize,
		ChunkTimeout: 40 * time.Millisecond,
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   15 * time.Millisecond,
	})

	require.NoError(t, dl.Download(context.Background(), 1))
	require.NoError(t, prog.doneErr)
	require.Equal(t, 1, prog.doneCnt)
	require.True(t, bytes.Equal(payload, dst.buf))
	require.NotEmpty(t, prog.retries)

	// 验证未出错的分片只下载过 1 次，不会因为其他分片重试而从头重下。
	for _, offset := range []int64{0, partSize, 3 * partSize, 5 * partSize, 7 * partSize, 8 * partSize} {
		require.Equal(t, 1, reqCount[offset], "chunk at offset %d should not be re-downloaded", offset)
	}
	require.Equal(t, 3, reqCount[2*partSize])
	require.Equal(t, 2, reqCount[4*partSize])
	require.Equal(t, 2, reqCount[6*partSize])
}

func TestDownloadFileReferenceExpiredDeduplicatedRefresh(t *testing.T) {
	const partSize = 4096
	payload := makePayload(partSize * 8)
	dst := newMemWriterAt(len(payload))

	var refreshCalls atomic.Int32
	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 2, FileReference: []byte("stale")},
		size: int64(len(payload)),
		dc:   5,
		to:   dst,
	}
	elem.refresh = func(ctx context.Context) error {
		refreshCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		elem.mu.Lock()
		elem.loc = &tg.InputDocumentFileLocation{ID: 2, FileReference: []byte("fresh")}
		elem.mu.Unlock()
		return nil
	}

	invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		docLoc := req.Location.(*tg.InputDocumentFileLocation)
		if string(docLoc.FileReference) == "stale" {
			return nil, tgerr.New(400, "FILE_REFERENCE_EXPIRED")
		}
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	})

	prog := &recordProgress{}
	dl := New(Options{
		Pool:         newStubPool(5, invoker),
		Threads:      4,
		Iter:         &sliceIter{elems: []Elem{elem}},
		Progress:     prog,
		PartSize:     partSize,
		ChunkTimeout: 100 * time.Millisecond,
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   15 * time.Millisecond,
	})

	require.NoError(t, dl.Download(context.Background(), 1))
	require.NoError(t, prog.doneErr)
	require.True(t, bytes.Equal(payload, dst.buf))
	require.Equal(t, int32(1), refreshCalls.Load(), "concurrent workers must share one refresh RPC")
}

func TestDownloadPermanentErrorReportsAndFailsFast(t *testing.T) {
	const partSize = 4096
	var calls atomic.Int32

	invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		calls.Add(1)
		return nil, tgerr.New(400, "FILE_ID_INVALID")
	})

	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 3},
		size: partSize * 4,
		dc:   5,
		to:   newMemWriterAt(partSize * 4),
	}
	prog := &recordProgress{}

	dl := New(Options{
		Pool:       newStubPool(5, invoker),
		Threads:    4,
		Iter:       &sliceIter{elems: []Elem{elem}},
		Progress:   prog,
		PartSize:   partSize,
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 15 * time.Millisecond,
	})

	require.NoError(t, dl.Download(context.Background(), 1))
	require.Equal(t, 1, prog.doneCnt)
	require.Error(t, prog.doneErr)
	require.True(t, tgerr.Is(prog.doneErr, "FILE_ID_INVALID"))
	require.Empty(t, prog.retries)
	require.LessOrEqual(t, calls.Load(), int32(4))
}

func TestDownloadFileMigrateSwitchesDC(t *testing.T) {
	const partSize = 4096
	payload := makePayload(partSize * 2)
	dst := newMemWriterAt(len(payload))

	pool := &stubPool{
		clients: map[int]*tg.Client{
			2: tg.NewClient(stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
				return nil, tgerr.New(303, "FILE_MIGRATE_5")
			})),
			5: tg.NewClient(stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
				end := min(int(req.Offset)+req.Limit, len(payload))
				return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
			})),
		},
		calls: make(map[int]int),
	}

	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 4},
		size: int64(len(payload)),
		dc:   2,
		to:   dst,
	}
	prog := &recordProgress{}
	dl := New(Options{
		Pool:     pool,
		Threads:  2,
		Iter:     &sliceIter{elems: []Elem{elem}},
		Progress: prog,
		PartSize: partSize,
	})

	require.NoError(t, dl.Download(context.Background(), 1))
	require.NoError(t, prog.doneErr)
	require.True(t, bytes.Equal(payload, dst.buf))
	require.GreaterOrEqual(t, pool.calls[5], 2)
}

func TestDownloadCancelReleasesGoroutines(t *testing.T) {
	const partSize = 4096
	runtime.GC()
	baseline := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	var once sync.Once

	invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		once.Do(func() { close(started) })
		<-ctx.Done()
		return nil, ctx.Err()
	})

	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 5},
		size: partSize * 8,
		dc:   5,
		to:   newMemWriterAt(partSize * 8),
	}
	prog := &recordProgress{}
	dl := New(Options{
		Pool:         newStubPool(5, invoker),
		Threads:      4,
		Iter:         &sliceIter{elems: []Elem{elem}},
		Progress:     prog,
		PartSize:     partSize,
		ChunkTimeout: 5 * time.Second,
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   15 * time.Millisecond,
	})

	done := make(chan error, 1)
	go func() {
		done <- dl.Download(ctx, 1)
	}()

	<-started
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("download did not exit promptly on cancel")
	}
	require.ErrorIs(t, prog.doneErr, context.Canceled)

	require.Eventually(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 20*time.Millisecond, "download workers leaked goroutines")
}

func TestDownloadNodeSwitchResetsPoolAndCompletes(t *testing.T) {
	const partSize = 4096
	payload := makePayload(partSize*6 + 500)
	dst := newMemWriterAt(len(payload))

	var (
		mu       sync.Mutex
		reqCount = make(map[int64]int)
		switched atomic.Bool
	)

	// 旧节点在前 2 个分片后进入黑洞（挂起直到单分片超时）；
	// 触发 ResetDC 后切换为健康新节点，剩余分片正常完成且不重下前 2 个分片。
	oldNode := tg.NewClient(stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		mu.Lock()
		reqCount[req.Offset]++
		mu.Unlock()
		if req.Offset >= 2*partSize {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	}))
	newNode := tg.NewClient(stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		mu.Lock()
		reqCount[req.Offset]++
		mu.Unlock()
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	}))

	pool := &stubPool{
		clients: map[int]*tg.Client{5: oldNode},
		calls:   make(map[int]int),
		resets:  make(map[int]int),
	}
	pool.onReset = func(dc int) bool {
		if switched.Swap(true) {
			return false
		}
		pool.mu.Lock()
		pool.clients[dc] = newNode
		pool.mu.Unlock()
		return true
	}

	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 6},
		size: int64(len(payload)),
		dc:   5,
		to:   dst,
	}
	prog := &recordProgress{}

	dl := New(Options{
		Pool:         pool,
		Threads:      2,
		Iter:         &sliceIter{elems: []Elem{elem}},
		Progress:     prog,
		PartSize:     partSize,
		ChunkTimeout: 40 * time.Millisecond,
		MinBackoff:   5 * time.Millisecond,
		MaxBackoff:   15 * time.Millisecond,
	})

	require.NoError(t, dl.Download(context.Background(), 1))
	require.NoError(t, prog.doneErr)
	require.True(t, switched.Load())
	require.GreaterOrEqual(t, pool.resets[5], 1)
	require.True(t, bytes.Equal(payload, dst.buf))
	require.Equal(t, 1, reqCount[0], "completed chunk 0 must not be re-downloaded after node switch")
	require.Equal(t, 1, reqCount[partSize], "completed chunk 1 must not be re-downloaded after node switch")
}

func TestDownloadShortChunkRetriesInsteadOfTruncating(t *testing.T) {
	const partSize = 4096
	payload := makePayload(partSize*4 + 321)
	dst := newMemWriterAt(len(payload))

	var (
		mu       sync.Mutex
		reqCount = make(map[int64]int)
	)
	invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		mu.Lock()
		reqCount[req.Offset]++
		n := reqCount[req.Offset]
		mu.Unlock()

		end := min(int(req.Offset)+req.Limit, len(payload))
		chunk := append([]byte(nil), payload[req.Offset:end]...)
		// 首次返回短读分片（含中间分片与尾分片），验证不会误截断为 EOF，而是重试补齐。
		if req.Offset == partSize && n == 1 {
			return &tg.UploadFile{Bytes: chunk[:partSize/2]}, nil
		}
		if req.Offset == 4*partSize && n == 1 {
			return &tg.UploadFile{Bytes: chunk[:100]}, nil
		}
		return &tg.UploadFile{Bytes: chunk}, nil
	})

	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 7},
		size: int64(len(payload)),
		dc:   5,
		to:   dst,
	}
	prog := &recordProgress{}

	dl := New(Options{
		Pool:       newStubPool(5, invoker),
		Threads:    2,
		Iter:       &sliceIter{elems: []Elem{elem}},
		Progress:   prog,
		PartSize:   partSize,
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 15 * time.Millisecond,
	})

	require.NoError(t, dl.Download(context.Background(), 1))
	require.NoError(t, prog.doneErr)
	require.True(t, bytes.Equal(payload, dst.buf))
	require.Equal(t, 2, reqCount[partSize])
	require.Equal(t, 2, reqCount[4*partSize])
	require.GreaterOrEqual(t, len(prog.retries), 2)
}

func TestDownloadResetDCThreshold(t *testing.T) {
	const partSize = 4096
	payload := makePayload(partSize * 2)

	t.Run("single EOF does not reset pool", func(t *testing.T) {
		var attempts atomic.Int32
		invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
			if req.Offset == 0 && attempts.Add(1) == 1 {
				return nil, io.EOF
			}
			end := min(int(req.Offset)+req.Limit, len(payload))
			return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
		})
		pool := newStubPool(5, invoker)
		elem := &stubElem{loc: &tg.InputDocumentFileLocation{ID: 8}, size: int64(len(payload)), dc: 5, to: newMemWriterAt(len(payload))}
		dl := New(Options{
			Pool:       pool,
			Threads:    1,
			Iter:       &sliceIter{elems: []Elem{elem}},
			Progress:   &recordProgress{},
			PartSize:   partSize,
			MinBackoff: 5 * time.Millisecond,
			MaxBackoff: 15 * time.Millisecond,
		})
		require.NoError(t, dl.Download(context.Background(), 1))
		require.Equal(t, 0, pool.resets[5])
	})

	t.Run("consecutive EOFs reset pool", func(t *testing.T) {
		var attempts atomic.Int32
		invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
			if req.Offset == 0 && attempts.Add(1) <= 2 {
				return nil, io.EOF
			}
			end := min(int(req.Offset)+req.Limit, len(payload))
			return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
		})
		pool := newStubPool(5, invoker)
		elem := &stubElem{loc: &tg.InputDocumentFileLocation{ID: 9}, size: int64(len(payload)), dc: 5, to: newMemWriterAt(len(payload))}
		dl := New(Options{
			Pool:       pool,
			Threads:    1,
			Iter:       &sliceIter{elems: []Elem{elem}},
			Progress:   &recordProgress{},
			PartSize:   partSize,
			MinBackoff: 5 * time.Millisecond,
			MaxBackoff: 15 * time.Millisecond,
		})
		require.NoError(t, dl.Download(context.Background(), 1))
		require.GreaterOrEqual(t, pool.resets[5], 1)
	})

	t.Run("single timeout resets pool immediately", func(t *testing.T) {
		var attempts atomic.Int32
		invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
			if req.Offset == 0 && attempts.Add(1) == 1 {
				return nil, context.DeadlineExceeded
			}
			end := min(int(req.Offset)+req.Limit, len(payload))
			return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
		})
		pool := newStubPool(5, invoker)
		elem := &stubElem{loc: &tg.InputDocumentFileLocation{ID: 10}, size: int64(len(payload)), dc: 5, to: newMemWriterAt(len(payload))}
		dl := New(Options{
			Pool:       pool,
			Threads:    1,
			Iter:       &sliceIter{elems: []Elem{elem}},
			Progress:   &recordProgress{},
			PartSize:   partSize,
			MinBackoff: 5 * time.Millisecond,
			MaxBackoff: 15 * time.Millisecond,
		})
		require.NoError(t, dl.Download(context.Background(), 1))
		require.Equal(t, 1, pool.resets[5])
	})
}

type barrierConcurrentWriter struct {
	mu      sync.Mutex
	buf     []byte
	arrived atomic.Int32
	ready   chan struct{}
}

func (b *barrierConcurrentWriter) ConcurrentWriterAt() bool { return true }

func (b *barrierConcurrentWriter) WriteAt(p []byte, off int64) (int, error) {
	// 若外层套了全局互斥锁，第二个 worker 无法进入 WriteAt，这里会直接死锁超时；
	// 只有跳过全局锁并发写入时两个 worker 才能同时到达屏障。
	if b.arrived.Add(1) == 2 {
		close(b.ready)
	}
	select {
	case <-b.ready:
	case <-time.After(time.Second):
		return 0, fmt.Errorf("WriteAt was serialized unexpectedly")
	}

	b.mu.Lock()
	copy(b.buf[off:], p)
	b.mu.Unlock()
	return len(p), nil
}

func TestDownloadConcurrentWriterAtSkipsGlobalMutex(t *testing.T) {
	// BestThreads 仅在文件 >= 1 MiB 时启用多线程，故构造 1 MiB + 2*4KiB 以确保 2 个 worker 并发运行。
	const partSize = 512 * 1024
	payload := makePayload(partSize*2 + 4096)
	dst := &barrierConcurrentWriter{
		buf:   make([]byte, len(payload)),
		ready: make(chan struct{}),
	}

	invoker := stubInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	})
	elem := &stubElem{
		loc:  &tg.InputDocumentFileLocation{ID: 11},
		size: int64(len(payload)),
		dc:   5,
		to:   dst,
	}
	prog := &recordProgress{}

	dl := New(Options{
		Pool:     newStubPool(5, invoker),
		Threads:  2,
		Iter:     &sliceIter{elems: []Elem{elem}},
		Progress: prog,
		PartSize: partSize,
	})
	require.NoError(t, dl.Download(context.Background(), 1))
	require.NoError(t, prog.doneErr)
	require.True(t, bytes.Equal(payload, dst.buf))
}
