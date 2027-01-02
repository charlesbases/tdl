package kv

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/go-faster/errors"
	"github.com/mitchellh/mapstructure"
	"go.etcd.io/bbolt"

	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/validator"
)

var boltOptions = &bbolt.Options{
	Timeout:      time.Second,
	NoGrowSync:   false,
	FreelistType: bbolt.FreelistArrayType,
}

func init() {
	register(DriverLegacy, func(m map[string]any) (Storage, error) {
		return newLegacy(m)
	})
}

func newLegacy(opts map[string]any) (*legacy, error) {
	type options struct {
		Path string `validate:"required" mapstructure:"path"`
	}

	var o options
	if err := mapstructure.WeakDecode(opts, &o); err != nil {
		return nil, errors.Wrap(err, "decode options")
	}

	if err := validator.Struct(&o); err != nil {
		return nil, errors.Wrap(err, "validate options")
	}

	if err := os.MkdirAll(filepath.Dir(o.Path), 0o755); err != nil {
		return nil, errors.Wrap(err, "create dir")
	}

	db, err := bbolt.Open(o.Path, os.ModePerm, boltOptions)
	if err != nil {
		return nil, errors.Wrap(err, "open db")
	}

	return &legacy{bolt: db}, nil
}

type legacy struct {
	bolt *bbolt.DB
}

func (l *legacy) Name() string {
	return DriverLegacy.String()
}

func (l *legacy) MigrateTo() (Meta, error) {
	meta := make(Meta)

	if err := l.bolt.View(func(tx *bbolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
			ns := string(name)
			meta[ns] = make(map[string][]byte)
			return b.ForEach(func(k, v []byte) error {
				meta[ns][string(k)] = bytes.Clone(v)
				return nil
			})
		})
	}); err != nil {
		return nil, errors.Wrap(err, "iterate buckets")
	}

	return meta, nil
}

func (l *legacy) MigrateFrom(meta Meta) error {
	return l.bolt.Update(func(tx *bbolt.Tx) error {
		for ns, pairs := range meta {
			b, err := tx.CreateBucketIfNotExists([]byte(ns))
			if err != nil {
				return errors.Wrap(err, "create bucket")
			}
			for key, value := range pairs {
				if err = b.Put([]byte(key), value); err != nil {
					return errors.Wrap(err, "put")
				}
			}
		}
		return nil
	})
}

func (l *legacy) Namespaces() ([]string, error) {
	namespaces := make([]string, 0)
	if err := l.bolt.View(func(tx *bbolt.Tx) error {
		return tx.ForEach(func(name []byte, _ *bbolt.Bucket) error {
			namespaces = append(namespaces, string(name))
			return nil
		})
	}); err != nil {
		return nil, errors.Wrap(err, "iterate namespaces")
	}
	return namespaces, nil
}

func (l *legacy) Open(ns string) (storage.Storage, error) {
	return l.open(ns)
}

func (l *legacy) OpenReadOnly(ns string) (storage.Storage, error) {
	if ns == "" {
		return nil, errors.New("namespace is required")
	}
	return &readOnlyBoltKV{db: l.bolt, ns: []byte(ns)}, nil
}

func (l *legacy) open(ns string) (*legacyKV, error) {
	if ns == "" {
		return nil, errors.New("namespace is required")
	}
	if err := l.bolt.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(ns))
		return err
	}); err != nil {
		return nil, errors.Wrap(err, "create bucket")
	}

	return &legacyKV{db: l.bolt, ns: []byte(ns)}, nil
}

func (l *legacy) Close() error {
	return l.bolt.Close()
}

type legacyKV struct {
	db *bbolt.DB
	ns []byte
}

func boltGet(db *bbolt.DB, ns []byte, key string) ([]byte, error) {
	var val []byte

	if err := db.View(func(tx *bbolt.Tx) error {
		bk := tx.Bucket(ns)
		if bk == nil {
			return nil
		}
		if raw := bk.Get([]byte(key)); raw != nil {
			// bbolt 切片仅在只读事务期内有效，返回前必须深拷贝。
			val = bytes.Clone(raw)
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if val == nil {
		return nil, storage.ErrNotFound
	}
	return val, nil
}

func (l *legacyKV) Get(_ context.Context, key string) ([]byte, error) {
	return boltGet(l.db, l.ns, key)
}

func (l *legacyKV) Set(_ context.Context, key string, value []byte) error {
	return l.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(l.ns).Put([]byte(key), value)
	})
}

func (l *legacyKV) Delete(_ context.Context, key string) error {
	return l.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(l.ns).Delete([]byte(key))
	})
}

type readOnlyBoltKV struct {
	db *bbolt.DB
	ns []byte
}

func (l *readOnlyBoltKV) Get(_ context.Context, key string) ([]byte, error) {
	return boltGet(l.db, l.ns, key)
}

func (l *readOnlyBoltKV) Set(context.Context, string, []byte) error { return ErrReadOnly }
func (l *readOnlyBoltKV) Delete(context.Context, string) error      { return ErrReadOnly }
