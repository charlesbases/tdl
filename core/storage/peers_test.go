package storage

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gotd/td/telegram/peers"
	"github.com/stretchr/testify/require"
)

type countingKV struct {
	mu   sync.RWMutex
	data map[string][]byte
	gets atomic.Int32
	sets atomic.Int32
}

func newCountingKV() *countingKV {
	return &countingKV{data: make(map[string][]byte)}
}

func (c *countingKV) Get(_ context.Context, k string) ([]byte, error) {
	c.gets.Add(1)
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.data[k]
	if !ok {
		return nil, ErrNotFound
	}
	return bytes.Clone(v), nil
}

func (c *countingKV) Set(_ context.Context, k string, v []byte) error {
	c.sets.Add(1)
	c.mu.Lock()
	c.data[k] = bytes.Clone(v)
	c.mu.Unlock()
	return nil
}

func (c *countingKV) Delete(_ context.Context, k string) error {
	c.mu.Lock()
	delete(c.data, k)
	c.mu.Unlock()
	return nil
}

func TestPeersCacheHitAndUnchangedSaveSkipsWrite(t *testing.T) {
	ctx := context.Background()
	backing := newCountingKV()
	ps := NewPeers(backing)

	key := peers.Key{Prefix: "channel_", ID: 42}
	val := peers.Value{AccessHash: 987654321}

	// 首次保存落盘一次，重复保存相同值跳过底层 Set。
	require.NoError(t, ps.Save(ctx, key, val))
	require.NoError(t, ps.Save(ctx, key, val))
	require.Equal(t, int32(1), backing.sets.Load())

	// 命中内存缓存，不触发底层 Get。
	got, found, err := ps.Find(ctx, key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, val, got)
	require.Equal(t, int32(0), backing.gets.Load())

	// AccessHash 变更时触发一次落盘并刷新缓存。
	val2 := peers.Value{AccessHash: 111222333}
	require.NoError(t, ps.Save(ctx, key, val2))
	require.Equal(t, int32(2), backing.sets.Load())
	got, found, err = ps.Find(ctx, key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, val2, got)

	// 手机号与 contactsHash 同样命中读缓存并跳过重复写盘。
	require.NoError(t, ps.SavePhone(ctx, "+10001", key))
	require.NoError(t, ps.SavePhone(ctx, "+10001", key))
	require.Equal(t, int32(3), backing.sets.Load())
	k, v, found, err := ps.FindPhone(ctx, "+10001")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, key, k)
	require.Equal(t, val2, v)
	require.Equal(t, int32(0), backing.gets.Load())

	require.NoError(t, ps.SaveContactsHash(ctx, 555))
	require.NoError(t, ps.SaveContactsHash(ctx, 555))
	require.Equal(t, int32(4), backing.sets.Load())
	h, err := ps.GetContactsHash(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(555), h)
	require.Equal(t, int32(0), backing.gets.Load())

	// 新实例冷启动只读一次底层 KV，随后命中新实例内存缓存。
	ps2 := NewPeers(backing)
	got2, found, err := ps2.Find(ctx, key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, val2, got2)
	require.Equal(t, int32(1), backing.gets.Load())

	_, _, err = ps2.Find(ctx, key)
	require.NoError(t, err)
	require.Equal(t, int32(1), backing.gets.Load())
}
