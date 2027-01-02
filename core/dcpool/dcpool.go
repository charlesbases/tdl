package dcpool

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"go.uber.org/multierr"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"

	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/middlewares/takeout"
)

const (
	defaultResetCooldown = 5 * time.Second
	dcCreateTimeout      = 15 * time.Second
	unTakeoutTimeout     = 5 * time.Second
)

var (
	testMode        = false
	errStaleDCReset = errors.New("dc pool reset while dialing")
)

// EnableTestMode enables test mode, which disables takeout and pooling and directly returns original client.
func EnableTestMode() {
	testMode = true
}

// Options configures a DC connection pool without imposing hardcoded file-pool ceilings.
type Options struct {
	Size        int64
	FileSize    int64 // <= 0 falls back to Size
	Middlewares []telegram.Middleware
}

type Pool interface {
	Client(ctx context.Context, dc int) *tg.Client
	Takeout(ctx context.Context, dc int) *tg.Client
	FileClient(ctx context.Context, dc int) *tg.Client
	FileTakeout(ctx context.Context, dc int) *tg.Client
	Default(ctx context.Context) *tg.Client
	// ResetDC tears down both file and metadata pools for dc (subject to cooldown).
	ResetDC(dc int) bool
	// ResetFileDC tears down only the file transfer pool for dc without disrupting metadata RPCs.
	ResetFileDC(dc int) bool
	// ResetMetadataDC tears down only the metadata pool for dc without disrupting active file streams.
	ResetMetadataDC(dc int) bool
	// ResetDefault tears down the metadata pool for the home DC.
	ResetDefault() bool
	Close() error
}

type pool struct {
	api           *telegram.Client
	size          int64
	fileSize      int64
	mu            *sync.Mutex
	middlewares   []telegram.Middleware
	resetCooldown time.Duration
	dialFn        func(ctx context.Context, dc int, size int64) (telegram.CloseInvoker, error)
	sf            singleflight.Group

	invokers     map[int]tg.Invoker
	closes       map[int]func() error
	metaGen      map[int]uint64
	metaInFlight map[int]int
	lastMetaRst  map[int]time.Time

	fileInvokers map[int]tg.Invoker
	fileCloses   map[int]func() error
	fileGen      map[int]uint64
	fileInFlight map[int]int
	lastFileRst  map[int]time.Time

	takeout int64
	closed  bool

	closingWG sync.WaitGroup
}

func NewPool(c *telegram.Client, size int64, middlewares ...telegram.Middleware) Pool {
	return New(c, Options{
		Size:        size,
		Middlewares: middlewares,
	})
}

func New(c *telegram.Client, opts Options) Pool {
	p := &pool{
		api:           c,
		size:          opts.Size,
		fileSize:      opts.FileSize,
		mu:            &sync.Mutex{},
		middlewares:   opts.Middlewares,
		resetCooldown: defaultResetCooldown,
		invokers:      make(map[int]tg.Invoker),
		closes:        make(map[int]func() error),
		metaGen:       make(map[int]uint64),
		metaInFlight:  make(map[int]int),
		lastMetaRst:   make(map[int]time.Time),
		fileInvokers:  make(map[int]tg.Invoker),
		fileCloses:    make(map[int]func() error),
		fileGen:       make(map[int]uint64),
		fileInFlight:  make(map[int]int),
		lastFileRst:   make(map[int]time.Time),
	}
	p.dialFn = p.createDCInvoker
	return p
}

func (p *pool) current() int {
	return p.api.Config().ThisDC
}

func (p *pool) filePoolSize() int64 {
	if p.fileSize > 0 {
		return p.fileSize
	}
	return p.size
}

func (p *pool) Client(ctx context.Context, dc int) *tg.Client {
	return tg.NewClient(p.getOrCreateInvoker(ctx, dc, false))
}

func (p *pool) FileClient(ctx context.Context, dc int) *tg.Client {
	return tg.NewClient(p.getOrCreateInvoker(ctx, dc, true))
}

func (p *pool) FileTakeout(ctx context.Context, dc int) *tg.Client {
	if testMode {
		return tg.NewClient(p.api)
	}

	sid, ok := p.ensureTakeout(ctx)
	if !ok {
		return p.FileClient(ctx, dc)
	}

	return tg.NewClient(chainMiddlewares(p.getOrCreateInvoker(ctx, dc, true), takeout.Middleware(sid)))
}

func (p *pool) Default(_ context.Context) *tg.Client {
	// 每次调用时动态获取当前主 DC invoker，避免长生命周期调用方（如 peers.Manager）
	// 在 ResetDefault 重建连接池后继续使用已关闭的旧连接。
	return tg.NewClient(defaultInvoker{pool: p})
}

type defaultInvoker struct {
	pool *pool
}

func (d defaultInvoker) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if testMode {
		return d.pool.api.Invoke(ctx, input, output)
	}
	return d.pool.getOrCreateInvoker(ctx, d.pool.current(), false).Invoke(ctx, input, output)
}

func (p *pool) poolKindMaps(file bool) (
	invokers map[int]tg.Invoker,
	closes map[int]func() error,
	gens map[int]uint64,
	inFlight map[int]int,
	size int64,
) {
	if file {
		return p.fileInvokers, p.fileCloses, p.fileGen, p.fileInFlight, p.filePoolSize()
	}
	return p.invokers, p.closes, p.metaGen, p.metaInFlight, p.size
}

func (p *pool) getOrCreateInvoker(ctx context.Context, dc int, file bool) tg.Invoker {
	// self-hosted Telegram server can't properly handle pooling connections,
	// so directly return original client
	if testMode {
		return p.api
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return p.api
	}
	invokers, closes, gens, inFlight, size := p.poolKindMaps(file)
	if i, ok := invokers[dc]; ok {
		p.mu.Unlock()
		return i
	}
	gen := gens[dc]
	p.mu.Unlock()

	// 按 (file, dc, gen) 维度做 singleflight 去重：并发 worker 复用同一轮跨 DC 握手，
	// 且独立超时 context 避免单个 worker 取消连坐其他等待方，世代号防止重置后的旧建连回写缓存。
	sfKey := fmt.Sprintf("%t:%d:%d", file, dc, gen)
	ch := p.sf.DoChan(sfKey, func() (any, error) {
		p.mu.Lock()
		if p.closed || gens[dc] != gen {
			p.mu.Unlock()
			return nil, errStaleDCReset
		}
		if existing, ok := invokers[dc]; ok {
			p.mu.Unlock()
			return existing, nil
		}
		inFlight[dc]++
		p.mu.Unlock()

		defer func() {
			p.mu.Lock()
			inFlight[dc]--
			if inFlight[dc] <= 0 {
				delete(inFlight, dc)
			}
			p.mu.Unlock()
		}()

		raw, err := p.dialFn(context.Background(), dc, size)
		if err != nil {
			return nil, err
		}

		wrapped := chainMiddlewares(raw, p.middlewares...)

		p.mu.Lock()
		if p.closed || gens[dc] != gen {
			p.mu.Unlock()
			_ = raw.Close()
			return nil, errStaleDCReset
		}
		if existing, ok := invokers[dc]; ok {
			p.mu.Unlock()
			_ = raw.Close()
			return existing, nil
		}
		closes[dc] = raw.Close
		invokers[dc] = wrapped
		p.mu.Unlock()

		return wrapped, nil
	})

	select {
	case <-ctx.Done():
		return p.api
	case res := <-ch:
		if res.Err != nil {
			if !errors.Is(res.Err, errStaleDCReset) {
				logctx.From(ctx).Error("create invoker", zap.Int("dc", dc), zap.Bool("file", file), zap.Error(res.Err))
			}
			return p.api // degraded
		}
		return res.Val.(tg.Invoker)
	}
}

func (p *pool) createDCInvoker(ctx context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
	if dc == p.current() {
		return p.api.Pool(size)
	}

	dialCtx, cancel := context.WithTimeout(ctx, dcCreateTimeout)
	defer cancel()
	return p.api.DC(dialCtx, dc, size)
}

func (p *pool) ResetDefault() bool {
	if testMode {
		return false
	}
	return p.ResetMetadataDC(p.current())
}

func (p *pool) ResetDC(dc int) bool {
	return p.resetDC(dc, true, true)
}

func (p *pool) ResetFileDC(dc int) bool {
	return p.resetDC(dc, true, false)
}

func (p *pool) ResetMetadataDC(dc int) bool {
	return p.resetDC(dc, false, true)
}

func (p *pool) resetDC(dc int, resetFile, resetMeta bool) bool {
	if testMode {
		return false
	}

	now := time.Now()
	p.mu.Lock()

	var (
		toClose []func() error
		changed bool
	)

	if resetFile {
		if last, ok := p.lastFileRst[dc]; !ok || now.Sub(last) >= p.resetCooldown {
			c, hasCached := p.fileCloses[dc]
			if hasCached || p.fileInFlight[dc] > 0 {
				if hasCached {
					toClose = append(toClose, c)
					delete(p.fileCloses, dc)
					delete(p.fileInvokers, dc)
				}
				p.fileGen[dc]++
				p.lastFileRst[dc] = now
				changed = true
			}
		}
	}

	if resetMeta {
		if last, ok := p.lastMetaRst[dc]; !ok || now.Sub(last) >= p.resetCooldown {
			c, hasCached := p.closes[dc]
			if hasCached || p.metaInFlight[dc] > 0 {
				if hasCached {
					toClose = append(toClose, c)
					delete(p.closes, dc)
					delete(p.invokers, dc)
				}
				p.metaGen[dc]++
				p.lastMetaRst[dc] = now
				changed = true
			}
		}
	}

	if !changed {
		p.mu.Unlock()
		return false
	}

	if len(toClose) > 0 {
		p.closingWG.Add(1)
	}
	p.mu.Unlock()

	if len(toClose) > 0 {
		// 异步关闭旧连接池并用 closingWG 托管，立即释放新节点重建路径且在 Close 时零协程泄漏。
		go func() {
			defer p.closingWG.Done()
			for _, c := range toClose {
				_ = c()
			}
		}()
	}

	return true
}

func (p *pool) Close() (err error) {
	p.mu.Lock()
	p.closed = true
	takeoutID := p.takeout
	p.takeout = 0

	var untakeoutInvoker tg.Invoker
	if takeoutID != 0 {
		homeDC := p.current()
		if inv, ok := p.invokers[homeDC]; ok {
			untakeoutInvoker = chainMiddlewares(inv, takeout.Middleware(takeoutID))
		} else {
			untakeoutInvoker = chainMiddlewares(p.api, takeout.Middleware(takeoutID))
		}
	}

	closes := make([]func() error, 0, len(p.closes)+len(p.fileCloses))
	for _, c := range p.closes {
		closes = append(closes, c)
	}
	for _, c := range p.fileCloses {
		closes = append(closes, c)
	}
	clear(p.closes)
	clear(p.invokers)
	clear(p.fileCloses)
	clear(p.fileInvokers)
	clear(p.lastMetaRst)
	clear(p.lastFileRst)
	p.mu.Unlock()

	if untakeoutInvoker != nil {
		utCtx, cancel := context.WithTimeout(context.Background(), unTakeoutTimeout)
		err = takeout.UnTakeout(utCtx, untakeoutInvoker)
		cancel()
	}

	for _, c := range closes {
		err = multierr.Append(err, c())
	}

	p.closingWG.Wait()
	return err
}

func (p *pool) ensureTakeout(ctx context.Context) (int64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.takeout != 0 {
		return p.takeout, true
	}

	sid, err := takeout.Takeout(ctx, p.api)
	if err != nil {
		logctx.From(ctx).Warn("takeout error", zap.Error(err))
		return 0, false
	}

	p.takeout = sid
	logctx.From(ctx).Info("get takeout id", zap.Int64("id", sid))
	return sid, true
}

func (p *pool) Takeout(ctx context.Context, dc int) *tg.Client {
	if testMode {
		return tg.NewClient(p.api)
	}

	sid, ok := p.ensureTakeout(ctx)
	if !ok {
		return p.Client(ctx, dc)
	}

	return tg.NewClient(chainMiddlewares(p.getOrCreateInvoker(ctx, dc, false), takeout.Middleware(sid)))
}
