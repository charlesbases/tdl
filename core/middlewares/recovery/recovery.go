package recovery

import (
	"context"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-faster/errors"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/logctx"
)

type recovery struct {
	ctx        context.Context
	newBackoff func() backoff.BackOff
}

func New(ctx context.Context, newBackoff func() backoff.BackOff) telegram.Middleware {
	return &recovery{
		ctx:        ctx,
		newBackoff: newBackoff,
	}
}

func (r *recovery) Handle(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		log := logctx.From(r.ctx)

		// 绑定调用 ctx 与客户端根 ctx，任一取消都立刻唤醒退避等待，不额外起协程。
		callCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(r.ctx, cancel)
		defer func() {
			stop()
			cancel()
		}()

		b := backoff.WithContext(r.newBackoff(), callCtx)

		return backoff.RetryNotify(func() error {
			if err := next.Invoke(callCtx, input, output); err != nil {
				if r.shouldRecover(callCtx, err) {
					return errors.Wrap(err, "recover")
				}

				return backoff.Permanent(err)
			}

			return nil
		}, b, func(err error, duration time.Duration) {
			log.Debug("Wait for connection recovery", zap.Error(err), zap.Duration("duration", duration))
		})
	}
}

func (r *recovery) shouldRecover(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	// 仅对非 Telegram 业务错误进行连接恢复重试。
	_, ok := tgerr.As(err)

	return !ok
}
