package transport

import (
	"context"
	"io"
	"net"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/pool"
	"github.com/gotd/td/tgerr"

	"github.com/iyear/tdl/core/util/tutil"
)

// FileMigrateDC extracts the target DC ID from a FILE_MIGRATE_* RPC error.
func FileMigrateDC(err error) (int, bool) {
	rpcErr, ok := tgerr.AsType(err, "FILE_MIGRATE")
	if !ok || rpcErr.Argument <= 0 {
		return 0, false
	}
	return rpcErr.Argument, true
}

// IsFileReferenceError reports whether err indicates an expired/invalid Telegram file reference.
func IsFileReferenceError(err error) bool {
	rpcErr, ok := tgerr.As(err)
	return ok && strings.HasPrefix(rpcErr.Type, "FILE_REFERENCE_")
}

// ShouldResetDC reports whether err indicates a blackholed, timed-out, or degraded
// connection pool (e.g. after proxy node switching). Single timeouts reset immediately;
// other transient blips require consecutive failures so isolated closes do not disrupt siblings.
func ShouldResetDC(err error, attempt int) bool {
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

// IsPermanentRPCError reports whether err is a non-recoverable transfer error.
// Non-RPC transport failures (EOF, proxy resets, timeouts) return false so callers may retry.
func IsPermanentRPCError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, tutil.ErrMessageDeleted) {
		return true
	}

	rpcErr, ok := tgerr.As(err)
	if !ok {
		return false
	}

	return !isTransientRPC(rpcErr)
}

// IsTransientMetadataError reports whether err during metadata RPCs is transient and retryable,
// failing fast on local parse errors, deleted messages, or permanent Telegram business errors.
func IsTransientMetadataError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, tutil.ErrMessageDeleted) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, pool.ErrConnDead) {
		return true
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	if rpcErr, ok := tgerr.As(err); ok {
		return isTransientRPC(rpcErr)
	}

	// 识别 gotd/代理传输层包装后的瞬态断连文本，避免把本地无效链接误判为可重试错误。
	msg := strings.ToLower(err.Error())
	for _, token := range []string{
		"engine forcibly closed",
		"engine was closed",
		"connection reset",
		"broken pipe",
		"dial proxy",
		"proxy connect",
		"dc closed",
		"wsarecv",
		"wsasend",
		"unexpected eof",
	} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}

func isTransientRPC(rpcErr *tgerr.Error) bool {
	if rpcErr.Code >= 500 || rpcErr.Code == -503 || rpcErr.Code == 420 {
		return true
	}
	if rpcErr.IsType("FLOOD_WAIT") || rpcErr.IsType("FLOOD_PREMIUM_WAIT") || rpcErr.IsType("FILE_MIGRATE") {
		return true
	}
	if strings.HasPrefix(rpcErr.Type, "FILE_REFERENCE_") {
		return true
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
		return true
	}
	return false
}

// BackoffDelay computes bounded exponential backoff, respecting Telegram FLOOD_WAIT when present.
func BackoffDelay(err error, attempt int, minBackoff, maxBackoff time.Duration) time.Duration {
	if fw, ok := tgerr.AsFloodWait(err); ok && fw > 0 {
		return fw
	}
	delay := minBackoff
	for i := 1; i < attempt && delay < maxBackoff; i++ {
		delay *= 2
		if delay > maxBackoff {
			delay = maxBackoff
		}
	}
	return delay
}

// Sleep waits for d or returns early if ctx is canceled.
func Sleep(ctx context.Context, d time.Duration) error {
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
