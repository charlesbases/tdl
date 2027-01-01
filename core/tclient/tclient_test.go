package tclient

import (
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/stretchr/testify/require"
)

func TestReconnectBackoffMeasuresFromFirstFailure(t *testing.T) {
	b := newReconnectBackoff(80 * time.Millisecond).(*reconnectBackoff)
	b.inner.InitialInterval = 10 * time.Millisecond
	b.Reset()

	// 模拟主连接健康运行超过 MaxElapsedTime，首次断连必须正常触发重连而不是直接 Stop。
	time.Sleep(100 * time.Millisecond)
	first := b.NextBackOff()
	require.NotEqual(t, backoff.Stop, first)
	require.Greater(t, first, time.Duration(0))

	// 连续断连超过 MaxElapsedTime 后才停止。
	time.Sleep(90 * time.Millisecond)
	require.Equal(t, backoff.Stop, b.NextBackOff())

	// 重新建连成功后 Reset，再次长运行后断连依然正常重连。
	b.Reset()
	time.Sleep(100 * time.Millisecond)
	require.NotEqual(t, backoff.Stop, b.NextBackOff())
}

func TestReconnectBackoffInfinite(t *testing.T) {
	b := newReconnectBackoff(0)
	b.Reset()

	for range 10 {
		d := b.NextBackOff()
		require.NotEqual(t, backoff.Stop, d)
		require.Greater(t, d, time.Duration(0))
	}
}
