package kv

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iyear/tdl/core/storage"
)

func forEachStorage(t *testing.T, fn func(e Storage, t *testing.T)) {
	storages := map[Driver]map[string]any{
		DriverBolt:   {"path": t.TempDir()},
		DriverLegacy: {"path": filepath.Join(t.TempDir(), "test.db")},
		DriverFile:   {"path": filepath.Join(t.TempDir(), "test.json")},
	}

	for driver, opts := range storages {
		storage, err := New(driver, opts)
		require.NoError(t, err)

		t.Run(driver.String(), func(t *testing.T) {
			fn(storage, t)
		})
		assert.NoError(t, storage.Close())
	}
}

func TestNew(t *testing.T) {
	tests := map[Driver][]struct {
		name    string
		opts    map[string]any
		wantErr bool
	}{
		DriverBolt: {
			{name: "valid", opts: map[string]any{"path": t.TempDir()}, wantErr: false},
			{name: "invalid", opts: map[string]any{"path": ""}, wantErr: true},
		},
		DriverLegacy: {
			{name: "valid", opts: map[string]any{"path": filepath.Join(t.TempDir(), "test.db")}, wantErr: false},
			{name: "invalid", opts: map[string]any{"path": ""}, wantErr: true},
		},
		DriverFile: {
			{name: "valid", opts: map[string]any{"path": filepath.Join(t.TempDir(), "test.json")}, wantErr: false},
		},
		Driver("unknown"): {
			{name: "unknown", opts: map[string]any{"path": ""}, wantErr: true},
		},
	}

	for driver, tests := range tests {
		for _, tt := range tests {
			t.Run(fmt.Sprintf("%v/%s", driver, tt.name), func(t *testing.T) {
				kv, err := New(driver, tt.opts)
				if tt.wantErr {
					assert.Error(t, err)
					assert.Nil(t, kv)
				} else {
					assert.NoError(t, err)
					assert.NotNil(t, kv)
					assert.NoError(t, kv.Close())
				}
			})
		}
	}
}

func TestStorage_Open(t *testing.T) {
	forEachStorage(t, func(e Storage, t *testing.T) {
		for _, ns := range []string{"foo", "bar", "foo"} {
			kv, err := e.Open(ns)
			require.NoError(t, err)
			require.NotNil(t, kv)
		}
	})
}

func TestStorage_Namespaces(t *testing.T) {
	namespaces := []string{"foo", "bar", "baz"}

	forEachStorage(t, func(e Storage, t *testing.T) {
		for _, ns := range namespaces {
			kv, err := e.Open(ns)
			require.NoError(t, err)
			require.NotNil(t, kv)
		}

		ns, err := e.Namespaces()
		require.NoError(t, err)
		require.ElementsMatch(t, namespaces, ns)
	})
}

func TestStorage_MigrateTo(t *testing.T) {
	meta := Meta{
		"foo": {
			"1": []byte("2"),
			"3": []byte("4"),
			"5": []byte("6"),
		},
		"bar": {
			"7":  []byte("8"),
			"9":  []byte("10"),
			"11": []byte("12"),
		},
	}

	forEachStorage(t, func(e Storage, t *testing.T) {
		for ns, pairs := range meta {
			kv, err := e.Open(ns)
			require.NoError(t, err)
			require.NotNil(t, kv)

			for key, value := range pairs {
				require.NoError(t, kv.Set(context.TODO(), key, value))
			}
		}

		m, err := e.MigrateTo()
		assert.NoError(t, err)
		assert.Equal(t, meta, m)
	})
}

func TestStorage_MigrateFrom(t *testing.T) {
	meta := Meta{
		"foo": {
			"1": []byte("2"),
			"3": []byte("4"),
			"5": []byte("6"),
		},
		"bar": {
			"7":  []byte("8"),
			"9":  []byte("10"),
			"11": []byte("12"),
		},
	}

	forEachStorage(t, func(e Storage, t *testing.T) {
		require.NoError(t, e.MigrateFrom(meta))

		for ns, pairs := range meta {
			kv, err := e.Open(ns)
			require.NoError(t, err)
			require.NotNil(t, kv)

			for key, value := range pairs {
				v, err := kv.Get(context.TODO(), key)
				require.NoError(t, err)
				require.Equal(t, value, v)
			}
		}
	})
}

func TestBoltGetAndMigrateToCloneValues(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	stg, err := New(DriverBolt, map[string]any{"path": dir})
	require.NoError(t, err)
	defer func() { require.NoError(t, stg.Close()) }()

	kvd, err := stg.Open("default")
	require.NoError(t, err)
	require.NoError(t, kvd.Set(ctx, "k", []byte("original-payload")))

	got, err := kvd.Get(ctx, "k")
	require.NoError(t, err)
	meta, err := stg.MigrateTo()
	require.NoError(t, err)
	migrated := meta["default"]["k"]

	// 覆盖同键并关闭底层 bbolt 后，已返回的克隆切片必须保持原值且可安全读写。
	require.NoError(t, kvd.Set(ctx, "k", []byte("overwritten-value")))
	require.NoError(t, stg.Close())

	require.Equal(t, []byte("original-payload"), got)
	require.Equal(t, []byte("original-payload"), migrated)
	got[0] = 'X'
	require.Equal(t, byte('X'), got[0])
}

func TestBoltOpenReadOnlyNoSideEffectsAndConcurrentReaders(t *testing.T) {
	ctx := context.Background()
	dataDir := filepath.Join(t.TempDir(), "missing-data")

	// 1) 库目录不存在时 OpenReadOnly 不创建目录/文件，且返回 ErrNotFound / ErrReadOnly。
	stg1, err := New(DriverBolt, map[string]any{"path": dataDir})
	require.NoError(t, err)
	roEmpty, err := OpenReadOnly(stg1, "default")
	require.NoError(t, err)
	_, err = roEmpty.Get(ctx, "session")
	require.ErrorIs(t, err, storage.ErrNotFound)
	require.ErrorIs(t, roEmpty.Set(ctx, "session", []byte("x")), ErrReadOnly)
	require.NoError(t, stg1.Close())
	_, statErr := os.Stat(dataDir)
	require.True(t, os.IsNotExist(statErr), "read-only open must not create storage directory")

	// 2) 写入数据后，多个只读句柄可同时打开并并发读取不冲突。
	writer, err := New(DriverBolt, map[string]any{"path": dataDir})
	require.NoError(t, err)
	rw, err := writer.Open("default")
	require.NoError(t, err)
	require.NoError(t, rw.Set(ctx, "k", []byte("hello")))
	require.NoError(t, writer.Close())

	r1, err := New(DriverBolt, map[string]any{"path": dataDir})
	require.NoError(t, err)
	defer func() { require.NoError(t, r1.Close()) }()
	r2, err := New(DriverBolt, map[string]any{"path": dataDir})
	require.NoError(t, err)
	defer func() { require.NoError(t, r2.Close()) }()

	kv1, err := OpenReadOnly(r1, "default")
	require.NoError(t, err)
	kv2, err := OpenReadOnly(r2, "default")
	require.NoError(t, err)

	v1, err := kv1.Get(ctx, "k")
	require.NoError(t, err)
	v2, err := kv2.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, []byte("hello"), v1)
	require.Equal(t, []byte("hello"), v2)
	require.ErrorIs(t, kv1.Set(ctx, "k", []byte("mut")), ErrReadOnly)
}
