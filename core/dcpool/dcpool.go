package dcpool

import (
	"context"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"go.uber.org/multierr"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/middlewares/takeout"
)

const (
	defaultMaxFilePoolSize = int64(4)
	defaultResetCooldown   = 5 * time.Second
	dcCreateTimeout        = 15 * time.Second
	unTakeoutTimeout       = 5 * time.Second
)

var testMode = false

// EnableTestMode enables test mode, which disables takeout and pooling and directly returns original client.
func EnableTestMode() {
	testMode = true
}

type Pool interface {
	Client(ctx context.Context, dc int) *tg.Client
	Takeout(ctx context.Context, dc int) *tg.Client
	FileClient(ctx context.Context, dc int) *tg.Client
	FileTakeout(ctx context.Context, dc int) *tg.Client
	Default(ctx context.Context) *tg.Client
	// ResetDC tears down cached pools for dc (subject to cooldown) so subsequent requests
	// dial fresh connections through the currently active proxy node.
	ResetDC(dc int) bool
	// ResetDefault tears down cached pools for the home DC.
	ResetDefault() bool
	Close() error
}

type pool struct {
	api           *telegram.Client
	size          int64
	mu            *sync.Mutex
	middlewares   []telegram.Middleware
	resetCooldown time.Duration

	invokers     map[int]tg.Invoker
	closes       map[int]func() error
	fileInvokers map[int]tg.Invoker
	fileCloses   map[int]func() error
	lastReset    map[int]time.Time
	takeout      int64
	closed       bool

	closingWG sync.WaitGroup
}

func NewPool(c *telegram.Client, size int64, middlewares ...telegram.Middleware) Pool {
	return &pool{
		api:           c,
		size:          size,
		mu:            &sync.Mutex{},
		middlewares:   middlewares,
		resetCooldown: defaultResetCooldown,
		invokers:      make(map[int]tg.Invoker),
		closes:        make(map[int]func() error),
		fileInvokers:  make(map[int]tg.Invoker),
		fileCloses:    make(map[int]func() error),
		lastReset:     make(map[int]time.Time),
	}
}

func (p *pool) current() int {
	return p.api.Config().ThisDC
}

func (p *pool) filePoolSize() int64 {
	if p.size > 0 && p.size < defaultMaxFilePoolSize {
		return p.size
	}
	return defaultMaxFilePoolSize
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
	invokers, closes := p.invokers, p.closes
	size := p.size
	if file {
		invokers, closes = p.fileInvokers, p.fileCloses
		size = p.filePoolSize()
	}
	if i, ok := invokers[dc]; ok {
		p.mu.Unlock()
		return i
	}
	p.mu.Unlock()

	// 在锁外创建连接池，避免跨 DC 建连/授权迁移期间阻塞 ResetDC 或其他 DC 访问。
	raw, err := p.createDCInvoker(ctx, dc, size)
	if err != nil {
		logctx.From(ctx).Error("create invoker", zap.Int("dc", dc), zap.Bool("file", file), zap.Error(err))
		return p.api // degraded
	}

	wrapped := chainMiddlewares(raw, p.middlewares...)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = raw.Close()
		return p.api
	}
	if existing, ok := invokers[dc]; ok {
		p.mu.Unlock()
		_ = raw.Close()
		return existing
	}
	closes[dc] = raw.Close
	invokers[dc] = wrapped
	p.mu.Unlock()

	return wrapped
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
	return p.ResetDC(p.current())
}

func (p *pool) ResetDC(dc int) bool {
	if testMode {
		return false
	}

	now := time.Now()
	p.mu.Lock()
	if last, ok := p.lastReset[dc]; ok && now.Sub(last) < p.resetCooldown {
		p.mu.Unlock()
		return false
	}

	var toClose []func() error
	if c, ok := p.fileCloses[dc]; ok {
		toClose = append(toClose, c)
		delete(p.fileCloses, dc)
		delete(p.fileInvokers, dc)
	}
	if c, ok := p.closes[dc]; ok {
		toClose = append(toClose, c)
		delete(p.closes, dc)
		delete(p.invokers, dc)
	}
	if len(toClose) == 0 {
		p.mu.Unlock()
		return false
	}

	p.lastReset[dc] = now
	p.closingWG.Add(1)
	p.mu.Unlock()

	// 异步关闭旧连接池并用 closingWG 托管，立即释放新节点重建路径且在 Close 时零协程泄漏。
	go func() {
		defer p.closingWG.Done()
		for _, c := range toClose {
			_ = c()
		}
	}()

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
	clear(p.lastReset)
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
