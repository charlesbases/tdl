package downloader

import (
	"container/heap"
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/syncio"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"go.uber.org/multierr"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/iyear/tdl/core/dcpool"
	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/util/tutil"
)

// MaxPartSize refer to https://core.telegram.org/api/files#downloading-files
const (
	MaxPartSize         = 1024 * 1024
	minPartAlign        = 4 * 1024
	defaultChunkTimeout = 30 * time.Second
	defaultMinBackoff   = 1 * time.Second
	defaultMaxBackoff   = 30 * time.Second
)

type Downloader struct {
	opts Options
}

type Options struct {
	Pool         dcpool.Pool
	Threads      int
	Iter         Iter
	Progress     Progress
	PartSize     int           // defaults to MaxPartSize
	ChunkTimeout time.Duration // defaults to 30s
	MinBackoff   time.Duration // defaults to 1s
	MaxBackoff   time.Duration // defaults to 30s
	MaxRetries   int           // <= 0 means retry indefinitely on transient errors
}

func New(opts Options) *Downloader {
	if opts.PartSize <= 0 || opts.PartSize%minPartAlign != 0 {
		opts.PartSize = MaxPartSize
	}
	if opts.ChunkTimeout <= 0 {
		opts.ChunkTimeout = defaultChunkTimeout
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = defaultMinBackoff
	}
	if opts.MaxBackoff < opts.MinBackoff {
		opts.MaxBackoff = max(defaultMaxBackoff, opts.MinBackoff)
	}
	if opts.Threads <= 0 {
		opts.Threads = 1
	}

	return &Downloader{opts: opts}
}

func (d *Downloader) Download(ctx context.Context, limit int) error {
	if limit <= 0 {
		limit = 1
	}

	wg, wgctx := errgroup.WithContext(ctx)
	wg.SetLimit(limit)

	for d.opts.Iter.Next(wgctx) {
		elem := d.opts.Iter.Value()

		wg.Go(func() error {
			d.opts.Progress.OnAdd(elem)

			err := d.download(wgctx, elem)
			d.opts.Progress.OnDone(elem, err)

			if err != nil {
				// 用户取消直接向上传播，停止其他并发任务。
				if errors.Is(err, context.Canceled) {
					return errors.Wrap(err, "download")
				}

				logctx.From(ctx).Error("Download error",
					zap.Any("element", elem),
					zap.Error(err),
				)
			}

			return nil
		})
	}

	waitErr := wg.Wait()
	if iterErr := d.opts.Iter.Err(); iterErr != nil {
		return errors.Wrap(iterErr, "iter")
	}

	return waitErr
}

func (d *Downloader) download(ctx context.Context, elem Elem) (rerr error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	logctx.From(ctx).Debug("Start download elem", zap.Any("elem", elem))

	var (
		writer     io.WriterAt
		chunkState ChunkState
		closeFn    func() error
	)

	if opener, ok := elem.(Opener); ok {
		target, err := opener.Open(d.opts.PartSize)
		if err != nil {
			return errors.Wrap(err, "open target")
		}
		writer = target
		chunkState = target.ChunkState()
		closeFn = target.Close
	} else {
		writer = elem.To()
	}

	if closeFn != nil {
		defer func() {
			// 所有 worker 均已 Wait 回收后才关闭文件，避免并发写已关闭句柄。
			multierr.AppendInto(&rerr, closeFn())
		}()
	}

	safeWriter := syncio.NewWriterAt(writer)
	totalSize := elem.File().Size()

	// 已知总大小时按分片调度，支持进程内失败分片精准重试与跨重启断点续传。
	if totalSize > 0 {
		return d.downloadChunked(ctx, elem, safeWriter, chunkState, totalSize)
	}

	return d.downloadStream(ctx, elem, safeWriter)
}

func (d *Downloader) clientForDC(ctx context.Context, elem Elem, dc int) *tg.Client {
	if elem.AsTakeout() {
		return d.opts.Pool.FileTakeout(ctx, dc)
	}
	return d.opts.Pool.FileClient(ctx, dc)
}

func (d *Downloader) downloadChunked(
	ctx context.Context,
	elem Elem,
	writer io.WriterAt,
	chunkState ChunkState,
	totalSize int64,
) error {
	partSize := d.opts.PartSize
	numChunks := int((totalSize + int64(partSize) - 1) / int64(partSize))

	sched := newChunkScheduler(numChunks, totalSize, int64(partSize), chunkState)
	if initial := sched.downloaded(); initial > 0 {
		d.opts.Progress.OnDownload(elem, ProgressState{
			Downloaded: initial,
			Total:      totalSize,
		})
	}
	if sched.allDone() {
		return nil
	}

	fileCtx, cancelFile := context.WithCancel(ctx)
	defer cancelFile()

	threads := min(tutil.BestThreads(totalSize, d.opts.Threads), max(1, sched.remaining()))
	gate := newRetryGate(d.opts.MinBackoff, d.opts.MaxBackoff, d.opts.MaxRetries)
	dc := atomic.Int64{}
	dc.Store(int64(elem.File().DC()))

	var (
		refreshMu    sync.Mutex
		refreshEpoch atomic.Uint64
		fatalMu      sync.Mutex
		fatalErr     error
		wg           sync.WaitGroup
	)

	setFatal := func(err error) {
		fatalMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		fatalMu.Unlock()
		sched.abort(err)
		cancelFile()
	}

	for range threads {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for {
				idx, ok, err := sched.next(fileCtx)
				if !ok {
					if err != nil && !errors.Is(err, context.Canceled) {
						setFatal(err)
					}
					return
				}

				// 断网时多线程共享单文件退避门控，避免雪崩式重复拨号。
				if err := gate.waitIfCooling(fileCtx); err != nil {
					sched.requeue(idx)
					return
				}

				offset := int64(idx) * int64(partSize)
				expectedLen := int(min(int64(partSize), totalSize-offset))
				epoch := refreshEpoch.Load()
				curDC := int(dc.Load())
				client := d.clientForDC(fileCtx, elem, curDC)
				loc := elem.File().Location()

				data, fetchErr := d.fetchChunk(fileCtx, client, loc, offset, partSize)
				if fetchErr == nil && len(data) < expectedLen {
					// 已知文件总大小时拒绝非预期短读，避免提前收束 EOF 导致静默截断。
					fetchErr = errors.Errorf("short chunk at offset %d: got %d, want %d", offset, len(data), expectedLen)
				}
				if fetchErr == nil {
					if len(data) > expectedLen {
						data = data[:expectedLen]
					}
					if len(data) > 0 {
						if _, werr := writer.WriteAt(data, offset); werr != nil {
							setFatal(errors.Wrap(werr, "write chunk"))
							return
						}
					}

					downloaded, merr := sched.markDone(idx, int64(len(data)))
					if merr != nil {
						setFatal(errors.Wrap(merr, "mark chunk done"))
						return
					}
					gate.onSuccess()
					d.opts.Progress.OnDownload(elem, ProgressState{
						Downloaded: downloaded,
						Total:      totalSize,
					})
					continue
				}

				if fileCtx.Err() != nil {
					sched.requeue(idx)
					return
				}

				// DC 迁移直接切换目标 DC 重试该分片，不计入卡顿失败。
				if migrateDC, migrated := fileMigrateDC(fetchErr); migrated && migrateDC != curDC {
					dc.Store(int64(migrateDC))
					sched.requeue(idx)
					continue
				}

				// FILE_REFERENCE 过期时多线程串行刷新一次，避免惊群重拉消息。
				if isFileReferenceError(fetchErr) {
					if rerr := d.refreshElem(fileCtx, elem, &refreshMu, &refreshEpoch, epoch); rerr == nil {
						sched.requeue(idx)
						continue
					} else {
						if fileCtx.Err() != nil {
							sched.requeue(idx)
							return
						}
						fetchErr = errors.Wrap(rerr, "refresh file reference")
					}
				}

				if isPermanentError(fetchErr) {
					sched.requeue(idx)
					setFatal(errors.Wrap(fetchErr, "get chunk"))
					return
				}

				sched.requeue(idx)
				waitDur, state, retryErr := gate.onFailure(fetchErr)
				if retryErr != nil {
					setFatal(retryErr)
					return
				}

				if shouldResetDC(fetchErr, state.Attempt) && d.opts.Pool.ResetDC(curDC) {
					logctx.From(ctx).Info("Reset DC pool after transport error",
						zap.Int("dc", curDC),
						zap.Int("attempt", state.Attempt),
						zap.Error(fetchErr),
					)
				}

				d.notifyRetry(elem, state)
				logctx.From(ctx).Warn("Download chunk failed, retrying",
					zap.Int("chunk", idx),
					zap.Int("attempt", state.Attempt),
					zap.Int("total_retries", state.TotalRetries),
					zap.Duration("next_retry_in", waitDur),
					zap.Error(fetchErr),
				)

				if err := sleepCtx(fileCtx, waitDur); err != nil {
					return
				}
			}
		}()
	}

	wg.Wait()

	if chunkState != nil {
		if ferr := chunkState.Flush(); ferr != nil {
			logctx.From(ctx).Warn("Flush chunk state failed", zap.Error(ferr))
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if fatalErr != nil {
		return fatalErr
	}
	return nil
}

// downloadStream handles rare files whose metadata reports Size <= 0.
func (d *Downloader) downloadStream(ctx context.Context, elem Elem, writer io.WriterAt) error {
	partSize := d.opts.PartSize
	gate := newRetryGate(d.opts.MinBackoff, d.opts.MaxBackoff, d.opts.MaxRetries)
	dc := elem.File().DC()

	var (
		refreshMu    sync.Mutex
		refreshEpoch atomic.Uint64
		offset       int64
	)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		epoch := refreshEpoch.Load()
		client := d.clientForDC(ctx, elem, dc)
		loc := elem.File().Location()

		data, fetchErr := d.fetchChunk(ctx, client, loc, offset, partSize)
		if fetchErr == nil {
			if len(data) > 0 {
				if _, werr := writer.WriteAt(data, offset); werr != nil {
					return errors.Wrap(werr, "write chunk")
				}
				offset += int64(len(data))
			}
			gate.onSuccess()
			d.opts.Progress.OnDownload(elem, ProgressState{
				Downloaded: offset,
				Total:      offset,
			})
			if len(data) < partSize {
				return nil
			}
			continue
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if migrateDC, migrated := fileMigrateDC(fetchErr); migrated && migrateDC != dc {
			dc = migrateDC
			continue
		}
		if isFileReferenceError(fetchErr) {
			if rerr := d.refreshElem(ctx, elem, &refreshMu, &refreshEpoch, epoch); rerr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if isPermanentError(rerr) {
					return errors.Wrap(rerr, "refresh file reference")
				}
				fetchErr = errors.Wrap(rerr, "refresh file reference")
			} else {
				continue
			}
		}
		if isPermanentError(fetchErr) {
			return errors.Wrap(fetchErr, "get chunk")
		}

		waitDur, state, retryErr := gate.onFailure(fetchErr)
		if retryErr != nil {
			return retryErr
		}
		if shouldResetDC(fetchErr, state.Attempt) && d.opts.Pool.ResetDC(dc) {
			logctx.From(ctx).Info("Reset DC pool after transport error",
				zap.Int("dc", dc),
				zap.Int("attempt", state.Attempt),
				zap.Error(fetchErr),
			)
		}
		d.notifyRetry(elem, state)
		if err := sleepCtx(ctx, waitDur); err != nil {
			return err
		}
	}
}

func (d *Downloader) fetchChunk(
	ctx context.Context,
	client *tg.Client,
	location tg.InputFileLocationClass,
	offset int64,
	limit int,
) ([]byte, error) {
	chunkCtx, cancel := context.WithTimeout(ctx, d.opts.ChunkTimeout)
	defer cancel()

	req := &tg.UploadGetFileRequest{
		Offset:   offset,
		Limit:    limit,
		Location: location,
	}
	req.SetPrecise(true)
	req.SetCDNSupported(false)

	res, err := client.UploadGetFile(chunkCtx, req)
	if err != nil {
		return nil, err
	}

	switch f := res.(type) {
	case *tg.UploadFile:
		return f.Bytes, nil
	case *tg.UploadFileCDNRedirect:
		return nil, errors.Errorf("unexpected CDN redirect to DC %d", f.DCID)
	default:
		return nil, errors.Errorf("unexpected upload.File response type %T", res)
	}
}

var errCannotRefresh = errors.New("file reference expired and element cannot refresh")

func (d *Downloader) refreshElem(
	ctx context.Context,
	elem Elem,
	mu *sync.Mutex,
	epoch *atomic.Uint64,
	seenEpoch uint64,
) error {
	refresher, ok := elem.(Refresher)
	if !ok {
		return errCannotRefresh
	}

	mu.Lock()
	defer mu.Unlock()

	if epoch.Load() != seenEpoch {
		return nil
	}
	if err := refresher.Refresh(ctx); err != nil {
		return err
	}
	epoch.Add(1)
	return nil
}

func (d *Downloader) notifyRetry(elem Elem, state RetryState) {
	if obs, ok := d.opts.Progress.(RetryObserver); ok {
		obs.OnRetry(elem, state)
	}
}

func fileMigrateDC(err error) (int, bool) {
	rpcErr, ok := tgerr.AsType(err, "FILE_MIGRATE")
	if !ok || rpcErr.Argument <= 0 {
		return 0, false
	}
	return rpcErr.Argument, true
}

func isFileReferenceError(err error) bool {
	rpcErr, ok := tgerr.As(err)
	return ok && strings.HasPrefix(rpcErr.Type, "FILE_REFERENCE_")
}

// shouldResetDC reports whether err indicates a blackholed, timed-out, or degraded
// connection pool (e.g. after proxy node switching). Single-chunk timeouts reset
// immediately; other transient transport blips require consecutive failures so routine
// single-connection closes by Telegram do not disrupt sibling streams.
func shouldResetDC(err error, attempt int) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if attempt < 2 {
		return false
	}
	rpcErr, ok := tgerr.As(err)
	if !ok {
		return true
	}
	return rpcErr.IsOneOf(
		"CONNECTION_LAYER_INVALID",
		"CONNECTION_NOT_INITED",
		"TIMEOUT",
		"Timedout",
	)
}

func isPermanentError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, tutil.ErrMessageDeleted) || errors.Is(err, errCannotRefresh) {
		return true
	}

	rpcErr, ok := tgerr.As(err)
	if !ok {
		// 非 Telegram 业务错误（EOF、连接断开、代理错误、单分片超时等）均可重试。
		return false
	}

	if rpcErr.Code >= 500 || rpcErr.Code == -503 || rpcErr.Code == 420 {
		return false
	}
	if rpcErr.IsType("FLOOD_WAIT") || rpcErr.IsType("FLOOD_PREMIUM_WAIT") || rpcErr.IsType("FILE_MIGRATE") {
		return false
	}
	if strings.HasPrefix(rpcErr.Type, "FILE_REFERENCE_") {
		return false
	}

	switch rpcErr.Type {
	case "CONNECTION_LAYER_INVALID",
		"CONNECTION_NOT_INITED",
		"TIMEOUT",
		"Timedout",
		"RPC_CALL_FAIL",
		"RPC_MCGET_FAIL",
		"WORKER_BUSY_TOO_LONG_RETRY",
		"No workers running",
		"memory limit exit":
		return false
	}

	return true
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// retryGate coordinates bounded exponential backoff across workers of a single file
// so simultaneous failures share one backoff step instead of hammering the network.
type retryGate struct {
	mu           sync.Mutex
	minBackoff   time.Duration
	maxBackoff   time.Duration
	maxRetries   int
	step         int
	attempt      int
	totalRetries int
	stalledSince time.Time
	gateUntil    time.Time
}

func newRetryGate(minBackoff, maxBackoff time.Duration, maxRetries int) *retryGate {
	return &retryGate{
		minBackoff: minBackoff,
		maxBackoff: maxBackoff,
		maxRetries: maxRetries,
	}
}

func (g *retryGate) onSuccess() {
	g.mu.Lock()
	g.step = 0
	g.attempt = 0
	g.stalledSince = time.Time{}
	g.gateUntil = time.Time{}
	g.mu.Unlock()
}

func (g *retryGate) waitIfCooling(ctx context.Context) error {
	g.mu.Lock()
	wait := time.Until(g.gateUntil)
	g.mu.Unlock()
	if wait <= 0 {
		return nil
	}
	return sleepCtx(ctx, wait)
}

func (g *retryGate) onFailure(err error) (time.Duration, RetryState, error) {
	now := time.Now()

	g.mu.Lock()
	defer g.mu.Unlock()

	g.attempt++
	g.totalRetries++
	if g.stalledSince.IsZero() {
		g.stalledSince = now
	}

	if g.maxRetries > 0 && g.attempt > g.maxRetries {
		return 0, RetryState{}, errors.Wrapf(err, "max retries (%d) exceeded", g.maxRetries)
	}

	var delay time.Duration
	if floodWait, ok := tgerr.AsFloodWait(err); ok && floodWait > 0 {
		delay = floodWait
	} else {
		// 仅在上一轮退避结束后推进退避阶梯，避免多线程同时报错瞬间拉满退避。
		if !now.Before(g.gateUntil) {
			delay = g.minBackoff
			for i := 0; i < g.step && delay < g.maxBackoff; i++ {
				delay *= 2
				if delay > g.maxBackoff {
					delay = g.maxBackoff
				}
			}
			g.step++
		} else {
			delay = time.Until(g.gateUntil)
		}
	}

	target := now.Add(delay)
	if target.After(g.gateUntil) {
		g.gateUntil = target
	}
	waitDur := max(time.Duration(0), time.Until(g.gateUntil))

	return waitDur, RetryState{
		Attempt:      g.attempt,
		TotalRetries: g.totalRetries,
		Err:          err,
		NextRetryIn:  waitDur,
		StalledSince: g.stalledSince,
	}, nil
}

// chunkScheduler assigns chunks in ascending order so writes stay sequential,
// prioritizing re-queued failed chunks before advancing the cursor.
type chunkScheduler struct {
	mu        sync.Mutex
	numChunks int
	totalSize int64
	partSize  int64
	state     ChunkState
	done      []bool
	doneBytes int64
	nextIdx   int
	inFlight  int
	requeued  intHeap
	waitCh    chan struct{}
	aborted   error
}

func newChunkScheduler(numChunks int, totalSize, partSize int64, state ChunkState) *chunkScheduler {
	s := &chunkScheduler{
		numChunks: numChunks,
		totalSize: totalSize,
		partSize:  partSize,
		state:     state,
		waitCh:    make(chan struct{}),
	}
	if state == nil {
		s.done = make([]bool, numChunks)
	} else {
		s.doneBytes = state.Downloaded()
	}
	return s
}

func (s *chunkScheduler) isDoneLocked(idx int) bool {
	if s.state != nil {
		return s.state.Has(idx)
	}
	return s.done[idx]
}

func (s *chunkScheduler) broadcastLocked() {
	close(s.waitCh)
	s.waitCh = make(chan struct{})
}

func (s *chunkScheduler) downloaded() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.doneBytes
}

func (s *chunkScheduler) remaining() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for i := s.nextIdx; i < s.numChunks; i++ {
		if !s.isDoneLocked(i) {
			count++
		}
	}
	return count + len(s.requeued)
}

func (s *chunkScheduler) allDone() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < s.numChunks; i++ {
		if !s.isDoneLocked(i) {
			return false
		}
	}
	return true
}

func (s *chunkScheduler) next(ctx context.Context) (int, bool, error) {
	for {
		s.mu.Lock()
		if s.aborted != nil {
			err := s.aborted
			s.mu.Unlock()
			return 0, false, err
		}

		for len(s.requeued) > 0 {
			idx := heap.Pop(&s.requeued).(int)
			if idx >= s.numChunks || s.isDoneLocked(idx) {
				continue
			}
			s.inFlight++
			s.mu.Unlock()
			return idx, true, nil
		}

		for s.nextIdx < s.numChunks && s.isDoneLocked(s.nextIdx) {
			s.nextIdx++
		}
		if s.nextIdx < s.numChunks {
			idx := s.nextIdx
			s.nextIdx++
			s.inFlight++
			s.mu.Unlock()
			return idx, true, nil
		}

		if s.inFlight == 0 {
			s.mu.Unlock()
			return 0, false, nil
		}

		ch := s.waitCh
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		case <-ch:
		}
	}
}

func (s *chunkScheduler) markDone(idx int, written int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.inFlight > 0 {
		s.inFlight--
	}

	if !s.isDoneLocked(idx) {
		if s.state != nil {
			if err := s.state.MarkDone(idx, written); err != nil {
				s.broadcastLocked()
				return s.doneBytes, err
			}
			s.doneBytes = s.state.Downloaded()
		} else {
			s.done[idx] = true
			s.doneBytes += written
		}
	}

	s.broadcastLocked()
	return s.doneBytes, nil
}

func (s *chunkScheduler) requeue(idx int) {
	s.mu.Lock()
	if s.inFlight > 0 {
		s.inFlight--
	}
	if s.aborted == nil && idx < s.numChunks && !s.isDoneLocked(idx) {
		heap.Push(&s.requeued, idx)
	}
	s.broadcastLocked()
	s.mu.Unlock()
}

func (s *chunkScheduler) abort(err error) {
	s.mu.Lock()
	if s.aborted == nil {
		s.aborted = err
	}
	s.broadcastLocked()
	s.mu.Unlock()
}

type intHeap []int

func (h intHeap) Len() int           { return len(h) }
func (h intHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h intHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *intHeap) Push(x any)        { *h = append(*h, x.(int)) }
func (h *intHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}
