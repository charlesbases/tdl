package login

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/consts"
	"github.com/iyear/tdl/pkg/key"
	"github.com/iyear/tdl/pkg/kv"
	"github.com/iyear/tdl/pkg/tclient"
)

const (
	whoamiProbeTimeout     = 10 * time.Second
	whoamiReconnectTimeout = 5 * time.Second
)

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

func Whoami(ctx context.Context) (WhoamiResult, error) {
	kvd, err := kv.From(ctx).Open(viper.GetString(consts.FlagNamespace))
	if err != nil {
		return WhoamiResult{}, errors.Wrap(err, "open kv")
	}

	cached, hasCached := loadAccount(ctx, kvd)
	rawSession, err := storage.NewSession(kvd, false).LoadSession(ctx)
	if err != nil {
		return WhoamiResult{}, errors.Wrap(err, "load session")
	}
	if len(rawSession) == 0 {
		if hasCached {
			_ = kvd.Delete(ctx, key.Account())
		}
		return WhoamiResult{LoggedIn: false, Verified: true}, nil
	}

	probeCtx, cancel := context.WithTimeout(ctx, whoamiProbeTimeout)
	defer cancel()

	client, err := tclient.New(probeCtx, tclient.Options{
		KV:               kvd,
		Proxy:            viper.GetString(consts.FlagProxy),
		NTP:              viper.GetString(consts.FlagNTP),
		ReconnectTimeout: whoamiReconnectTimeout,
	}, false)
	if err != nil {
		return resolveWhoami(ctx, kvd, cached, hasCached, func(context.Context) (*tg.User, bool, error) {
			return nil, false, err
		}), nil
	}

	return resolveWhoami(ctx, kvd, cached, hasCached, func(ctx context.Context) (*tg.User, bool, error) {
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
			saveAccount(ctx, kvd, info)
			return WhoamiResult{
				LoggedIn:  true,
				Verified:  true,
				ID:        info.ID,
				Username:  info.Username,
				Name:      info.Name,
				LoginType: info.LoginType,
			}
		}
		_ = kvd.Delete(ctx, key.Account())
		return WhoamiResult{LoggedIn: false, Verified: true}
	}

	if isUnauthorizedError(err) {
		_ = kvd.Delete(ctx, key.Account())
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
