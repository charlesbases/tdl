package login

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/key"
	"github.com/iyear/tdl/pkg/kv"
	"github.com/iyear/tdl/pkg/tclient"
)

const (
	whoamiProbeTimeout     = 10 * time.Second
	whoamiReconnectTimeout = 5 * time.Second
)

type WhoamiOptions struct {
	Namespace string
	Proxy     string
	NTP       string
}

type AccountInfo struct {
	ID        int64  `json:"id,omitempty"`
	Username  string `json:"username,omitempty"`
	Name      string `json:"name,omitempty"`
	LoginType string `json:"login_type,omitempty"`
}

type WhoamiResult struct {
	LoggedIn  bool   `json:"logged_in"`
	Verified  bool   `json:"verified"`
	ID        int64  `json:"id,omitempty"`
	Username  string `json:"username,omitempty"`
	Name      string `json:"name,omitempty"`
	LoginType string `json:"login_type,omitempty"`
	Error     string `json:"error,omitempty"`
}

func accountFromUser(user *tg.User, loginType string) AccountInfo {
	name := strings.TrimSpace(strings.TrimSpace(user.FirstName) + " " + strings.TrimSpace(user.LastName))
	return AccountInfo{
		ID:        user.ID,
		Username:  user.Username,
		Name:      name,
		LoginType: loginType,
	}
}

func saveAccount(ctx context.Context, kvd storage.Storage, info AccountInfo) {
	b, err := json.Marshal(info)
	if err != nil {
		logctx.From(ctx).Warn("marshal account info", zap.Error(err))
		return
	}
	if err := kvd.Set(ctx, key.Account(), b); err != nil {
		logctx.From(ctx).Warn("save account info", zap.Error(err))
	}
}

func loadAccount(ctx context.Context, kvd storage.Storage) (AccountInfo, bool) {
	b, err := kvd.Get(ctx, key.Account())
	if err != nil || len(b) == 0 {
		return AccountInfo{}, false
	}
	var info AccountInfo
	if err := json.Unmarshal(b, &info); err != nil {
		return AccountInfo{}, false
	}
	return info, true
}

func isUnauthorizedError(err error) bool {
	return tgerr.Is(err,
		"AUTH_KEY_UNREGISTERED",
		"AUTH_KEY_INVALID",
		"AUTH_KEY_DUPLICATED",
		"SESSION_REVOKED",
		"SESSION_EXPIRED",
		"USER_DEACTIVATED",
		"USER_DEACTIVATED_BAN",
	)
}

// overlayKV keeps whoami's online probe non-mutating against read-only storage so
// gotd's internal StoreSession calls never fail or require a bbolt write lock.
type overlayKV struct {
	base storage.Storage
	mu   sync.RWMutex
	mem  map[string][]byte
	del  map[string]struct{}
}

func newOverlayKV(base storage.Storage) *overlayKV {
	return &overlayKV{
		base: base,
		mem:  make(map[string][]byte),
		del:  make(map[string]struct{}),
	}
}

func (o *overlayKV) Get(ctx context.Context, k string) ([]byte, error) {
	o.mu.RLock()
	if _, deleted := o.del[k]; deleted {
		o.mu.RUnlock()
		return nil, storage.ErrNotFound
	}
	if v, ok := o.mem[k]; ok {
		o.mu.RUnlock()
		return bytes.Clone(v), nil
	}
	o.mu.RUnlock()
	return o.base.Get(ctx, k)
}

func (o *overlayKV) Set(_ context.Context, k string, v []byte) error {
	o.mu.Lock()
	delete(o.del, k)
	o.mem[k] = bytes.Clone(v)
	o.mu.Unlock()
	return nil
}

func (o *overlayKV) Delete(_ context.Context, k string) error {
	o.mu.Lock()
	delete(o.mem, k)
	o.del[k] = struct{}{}
	o.mu.Unlock()
	return nil
}

// lazyWriteKV defers upgrading from read-only to read-write storage until a mutation is actually needed.
type lazyWriteKV struct {
	stg kv.Storage
	ns  string
	ro  storage.Storage

	once sync.Once
	rw   storage.Storage
	err  error
}

func (l *lazyWriteKV) Get(ctx context.Context, k string) ([]byte, error) {
	return l.ro.Get(ctx, k)
}

func (l *lazyWriteKV) openRW() (storage.Storage, error) {
	l.once.Do(func() {
		l.rw, l.err = l.stg.Open(l.ns)
	})
	return l.rw, l.err
}

func (l *lazyWriteKV) Set(ctx context.Context, k string, v []byte) error {
	rw, err := l.openRW()
	if err != nil {
		return err
	}
	return rw.Set(ctx, k, v)
}

func (l *lazyWriteKV) Delete(ctx context.Context, k string) error {
	rw, err := l.openRW()
	if err != nil {
		return err
	}
	return rw.Delete(ctx, k)
}

func Whoami(ctx context.Context, stg kv.Storage, opts WhoamiOptions) (WhoamiResult, error) {
	roKV, err := kv.OpenReadOnly(stg, opts.Namespace)
	if err != nil {
		return WhoamiResult{}, errors.Wrap(err, "open kv")
	}
	persistKV := &lazyWriteKV{stg: stg, ns: opts.Namespace, ro: roKV}

	cached, hasCached := loadAccount(ctx, roKV)
	rawSession, err := storage.NewSession(roKV, false).LoadSession(ctx)
	if err != nil {
		return WhoamiResult{}, errors.Wrap(err, "load session")
	}
	if len(rawSession) == 0 {
		if hasCached {
			_ = persistKV.Delete(ctx, key.Account())
		}
		return WhoamiResult{LoggedIn: false, Verified: true}, nil
	}

	probeCtx, cancel := context.WithTimeout(ctx, whoamiProbeTimeout)
	defer cancel()

	client, err := tclient.New(probeCtx, tclient.Options{
		KV:               newOverlayKV(roKV),
		Proxy:            opts.Proxy,
		NTP:              opts.NTP,
		ReconnectTimeout: whoamiReconnectTimeout,
	}, false)
	if err != nil {
		return resolveWhoami(ctx, persistKV, cached, hasCached, func(context.Context) (*tg.User, bool, error) {
			return nil, false, err
		}), nil
	}

	return resolveWhoami(ctx, persistKV, cached, hasCached, func(ctx context.Context) (*tg.User, bool, error) {
		var (
			user       *tg.User
			authorized bool
		)
		runErr := client.Run(probeCtx, func(ctx context.Context) error {
			status, err := client.Auth().Status(ctx)
			if err != nil {
				return err
			}
			authorized = status.Authorized
			user = status.User
			return nil
		})
		return user, authorized, runErr
	}), nil
}

func resolveWhoami(
	ctx context.Context,
	kvd storage.Storage,
	cached AccountInfo,
	hasCached bool,
	probe func(context.Context) (*tg.User, bool, error),
) WhoamiResult {
	user, authorized, err := probe(ctx)
	if err == nil {
		if authorized && user != nil {
			info := accountFromUser(user, cached.LoginType)
			// 仅当缓存发生变化时才落盘，避免每次 whoami 触发 bbolt 写锁与刷盘。
			if !hasCached || cached != info {
				saveAccount(ctx, kvd, info)
			}
			return WhoamiResult{
				LoggedIn:  true,
				Verified:  true,
				ID:        info.ID,
				Username:  info.Username,
				Name:      info.Name,
				LoginType: info.LoginType,
			}
		}
		if hasCached {
			_ = kvd.Delete(ctx, key.Account())
		}
		return WhoamiResult{LoggedIn: false, Verified: true}
	}

	if isUnauthorizedError(err) {
		if hasCached {
			_ = kvd.Delete(ctx, key.Account())
		}
		return WhoamiResult{LoggedIn: false, Verified: true}
	}

	// 网络/代理暂不可用时保留本地已记录账号，避免离线状态下误判为未登录。
	if hasCached && cached.ID != 0 {
		return WhoamiResult{
			LoggedIn:  true,
			Verified:  false,
			ID:        cached.ID,
			Username:  cached.Username,
			Name:      cached.Name,
			LoginType: cached.LoginType,
			Error:     err.Error(),
		}
	}

	return WhoamiResult{
		LoggedIn: false,
		Verified: false,
		Error:    err.Error(),
	}
}
