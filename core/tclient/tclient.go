package tclient

import (
	"context"
	"fmt"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-faster/errors"
	"github.com/gotd/contrib/clock"
	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/log/logzap"
	tdclock "github.com/gotd/td/clock"
	"github.com/gotd/td/exchange"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"golang.org/x/net/proxy"

	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/middlewares/recovery"
	"github.com/iyear/tdl/core/middlewares/retry"
	"github.com/iyear/tdl/core/util/netutil"
	"github.com/iyear/tdl/core/util/tutil"
)

// dc values can be overridden globally
var (
	DCList     dcs.List
	DC         int
	PublicKeys []exchange.PublicKey
)

type Options struct {
	AppID            int
	AppHash          string
	Session          telegram.SessionStorage
	Middlewares      []telegram.Middleware
	Proxy            string
	NTP              string
	ReconnectTimeout time.Duration
	UpdateHandler    telegram.UpdateHandler
}

// New creates new telegram client with given options.
// Default middlewares(retry, recovery, flood wait) always added.
func New(ctx context.Context, o Options) (*telegram.Client, error) {
	// process clock
	tclock := tdclock.System
	if ntp := o.NTP; ntp != "" {
		var err error
		tclock, err = clock.NewNTP(ntp)
		if err != nil {
			return nil, errors.Wrap(err, "create network clock")
		}
	}

	// process proxy
	var dialer dcs.DialFunc = proxy.Direct.DialContext
	if p := o.Proxy; p != "" {
		d, err := netutil.NewProxy(p)
		if err != nil {
			return nil, errors.Wrap(err, "get dialer")
		}
		dialer = d.DialContext
	}

	opts := telegram.Options{
		Resolver: dcs.Plain(dcs.PlainOptions{
			Dial: dialer,
		}),
		ReconnectionBackoff: func() backoff.BackOff {
			return newReconnectBackoff(o.ReconnectTimeout)
		},
		DC:             DC,
		DCList:         DCList,
		PublicKeys:     PublicKeys,
		UpdateHandler:  o.UpdateHandler,
		Device:         tutil.Device,
		SessionStorage: o.Session,
		RetryInterval:  5 * time.Second,
		MaxRetries:     5,
		DialTimeout:    10 * time.Second,
		Middlewares:    append(NewDefaultMiddlewares(ctx, o.ReconnectTimeout), o.Middlewares...),
		Clock:          tclock,
		Logger:         logzap.New(logctx.From(ctx).Named("td")),
	}

	return telegram.NewClient(o.AppID, o.AppHash, opts), nil
}

const defaultRecoveryTimeout = 15 * time.Second

func NewDefaultMiddlewares(ctx context.Context, timeout time.Duration) []telegram.Middleware {
	// 单次 RPC 恢复时间上限收束在 15s 内，避免节点切换或断网时在中间件长时间无声退避，
	// 尽快交回上层触发 DC 连接池重建与卡顿状态展示。
	recoveryTimeout := timeout
	if recoveryTimeout == 0 || recoveryTimeout > defaultRecoveryTimeout {
		recoveryTimeout = defaultRecoveryTimeout
	}

	return []telegram.Middleware{
		recovery.New(ctx, func() backoff.BackOff {
			return newBackoff(recoveryTimeout)
		}),
		retry.New(5),
		floodwait.NewSimpleWaiter(),
	}
}

func newBackoff(timeout time.Duration) *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()

	b.Multiplier = 1.1
	b.MaxElapsedTime = timeout
	b.MaxInterval = 10 * time.Second
	return b
}

// reconnectBackoff delays starting ExponentialBackOff's MaxElapsedTime clock until
// the first NextBackOff call after Reset so healthy uptime never exhausts ReconnectTimeout.
type reconnectBackoff struct {
	inner *backoff.ExponentialBackOff
	armed bool
}

func newReconnectBackoff(timeout time.Duration) backoff.BackOff {
	return &reconnectBackoff{
		inner: newBackoff(timeout),
		armed: true,
	}
}

func (r *reconnectBackoff) Reset() {
	r.armed = true
	r.inner.Reset()
}

func (r *reconnectBackoff) NextBackOff() time.Duration {
	if r.armed {
		r.armed = false
		r.inner.Reset()
	}
	return r.inner.NextBackOff()
}

func RunWithAuth(ctx context.Context, client *telegram.Client, f func(ctx context.Context) error) error {
	return client.Run(ctx, func(ctx context.Context) error {
		status, err := client.Auth().Status(ctx)
		if err != nil {
			return err
		}
		if !status.Authorized {
			return fmt.Errorf("not authorized. please login first")
		}

		return f(ctx)
	})
}
