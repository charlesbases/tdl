package login

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/stretchr/testify/require"

	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/key"
)

type memStorage struct {
	data map[string][]byte
}

func newMemStorage() *memStorage {
	return &memStorage{data: make(map[string][]byte)}
}

func (m *memStorage) Get(_ context.Context, k string) ([]byte, error) {
	v, ok := m.data[k]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return append([]byte(nil), v...), nil
}

func (m *memStorage) Set(_ context.Context, k string, v []byte) error {
	m.data[k] = append([]byte(nil), v...)
	return nil
}

func (m *memStorage) Delete(_ context.Context, k string) error {
	delete(m.data, k)
	return nil
}

func TestRunQRAuthLoopRefreshesOnTokenExpired(t *testing.T) {
	loggedInCh := make(chan struct{}, 1)
	var attempts, expired int

	err := runQRAuthLoop(context.Background(), loggedInCh, func() error {
		attempts++
		if attempts == 1 {
			// 模拟过期前遗留的未消费信号，确认刷新前已被排空。
			loggedInCh <- struct{}{}
			return tgerr.New(400, "AUTH_TOKEN_EXPIRED")
		}
		select {
		case <-loggedInCh:
			t.Fatal("stale loggedIn signal was not drained before retry")
		default:
		}
		return nil
	}, func() {
		expired++
	})

	require.NoError(t, err)
	require.Equal(t, 2, attempts)
	require.Equal(t, 1, expired)
}

func TestOnLoginTokenNotifiesImmediatelyAndLatches(t *testing.T) {
	d := tg.NewUpdateDispatcher()
	var scanned int
	loggedIn := onLoginToken(&d, func() {
		scanned++
	})

	updates := &tg.UpdateShort{Update: &tg.UpdateLoginToken{}}
	require.NoError(t, d.Handle(context.Background(), updates))
	require.Equal(t, 1, scanned)

	// 重复推送不阻塞，且缓冲通道保留单次就绪信号。
	require.NoError(t, d.Handle(context.Background(), updates))
	require.Equal(t, 2, scanned)

	select {
	case <-loggedIn:
	default:
		t.Fatal("expected loggedIn channel to be signaled")
	}
}

func TestRunQRAuthLoopStopsOnCancelOrOtherError(t *testing.T) {
	t.Run("stops when context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var attempts int
		err := runQRAuthLoop(ctx, make(chan struct{}, 1), func() error {
			attempts++
			return tgerr.New(400, "AUTH_TOKEN_EXPIRED")
		}, nil)
		require.True(t, tgerr.Is(err, "AUTH_TOKEN_EXPIRED"))
		require.Equal(t, 1, attempts)
	})

	t.Run("returns non-expired errors directly", func(t *testing.T) {
		var attempts int
		target := tgerr.New(401, "SESSION_PASSWORD_NEEDED")
		err := runQRAuthLoop(context.Background(), make(chan struct{}, 1), func() error {
			attempts++
			return target
		}, nil)
		require.ErrorIs(t, err, target)
		require.Equal(t, 1, attempts)
	})
}

func TestResolveWhoamiStatesAndAccountPersistence(t *testing.T) {
	ctx := context.Background()

	t.Run("authorized merges login_type and persists account", func(t *testing.T) {
		kv := newMemStorage()
		cached := AccountInfo{ID: 123, LoginType: TypeDesktop.String()}
		saveAccount(ctx, kv, cached)

		res := resolveWhoami(ctx, kv, cached, true, func(context.Context) (*tg.User, bool, error) {
			return &tg.User{ID: 123, Username: "alice", FirstName: "Alice", LastName: "Smith"}, true, nil
		})
		require.Equal(t, WhoamiResult{
			LoggedIn:  true,
			Verified:  true,
			ID:        123,
			Username:  "alice",
			Name:      "Alice Smith",
			LoginType: "desktop",
		}, res)

		saved, ok := loadAccount(ctx, kv)
		require.True(t, ok)
		require.Equal(t, "alice", saved.Username)
		require.Equal(t, "desktop", saved.LoginType)
	})

	t.Run("revoked or unauthorized clears stale cached account", func(t *testing.T) {
		kv := newMemStorage()
		cached := AccountInfo{ID: 123, Username: "alice", LoginType: TypeQr.String()}
		saveAccount(ctx, kv, cached)

		res := resolveWhoami(ctx, kv, cached, true, func(context.Context) (*tg.User, bool, error) {
			return nil, false, tgerr.New(401, "SESSION_REVOKED")
		})
		require.Equal(t, WhoamiResult{LoggedIn: false, Verified: true}, res)
		_, ok := loadAccount(ctx, kv)
		require.False(t, ok)
	})

	t.Run("network error falls back to cached account offline", func(t *testing.T) {
		kv := newMemStorage()
		cached := AccountInfo{ID: 123, Username: "alice", LoginType: TypeQr.String()}
		saveAccount(ctx, kv, cached)

		res := resolveWhoami(ctx, kv, cached, true, func(context.Context) (*tg.User, bool, error) {
			return nil, false, io.EOF
		})
		require.True(t, res.LoggedIn)
		require.False(t, res.Verified)
		require.Equal(t, int64(123), res.ID)
		require.Equal(t, "alice", res.Username)
		require.Equal(t, "qr", res.LoginType)
		require.NotEmpty(t, res.Error)
	})

	t.Run("corrupted account json ignored safely", func(t *testing.T) {
		kv := newMemStorage()
		require.NoError(t, kv.Set(ctx, key.Account(), []byte("{broken json")))
		_, ok := loadAccount(ctx, kv)
		require.False(t, ok)

		res := resolveWhoami(ctx, kv, AccountInfo{}, false, func(context.Context) (*tg.User, bool, error) {
			return nil, false, errors.New("dial proxy timeout")
		})
		require.False(t, res.LoggedIn)
		require.False(t, res.Verified)
	})
}
