package kv

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-faster/errors"
	"github.com/mitchellh/mapstructure"
	"go.etcd.io/bbolt"
	"go.uber.org/multierr"

	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/validator"
)

func init() {
	register(DriverBolt, func(m map[string]any) (Storage, error) { return newBolt(m) })
}

type bolt struct {
	path  string
	dbs   map[string]*bbolt.DB
	roDBs map[string]*bbolt.DB
	mu    *sync.Mutex
}

func newBolt(opts map[string]any) (*bolt, error) {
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

	return &bolt{
		path:  o.Path,
		dbs:   make(map[string]*bbolt.DB),
		roDBs: make(map[string]*bbolt.DB),
		mu:    &sync.Mutex{},
	}, nil
}

func (b *bolt) Name() string {
	return DriverBolt.String()
}

func (b *bolt) MigrateTo() (Meta, error) {
	meta := make(Meta)

	if err := b.walk(func(path string) (rerr error) {
		ns := filepath.Base(path)
		meta[ns] = make(map[string][]byte)

		db, err := b.open(ns)
		if err != nil {
			return errors.Wrap(err, "open")
		}

		return db.db.View(func(tx *bbolt.Tx) error {
			bk := tx.Bucket(db.ns)
			if bk == nil {
				return nil
			}
			return bk.ForEach(func(k, v []byte) error {
				// 拷贝 bbolt 事务内 mmap 切片，避免事务关闭后悬空引用。
				meta[ns][string(k)] = bytes.Clone(v)
				return nil
			})
		})
	}); err != nil {
		return nil, errors.Wrap(err, "walk")
	}

	return meta, nil
}

func (b *bolt) MigrateFrom(meta Meta) error {
	for ns, pairs := range meta {
		db, err := b.open(ns)
		if err != nil {
			return errors.Wrap(err, "open")
		}

		if err = db.db.Update(func(tx *bbolt.Tx) error {
			bk, err := tx.CreateBucketIfNotExists(db.ns)
			if err != nil {
				return errors.Wrap(err, "create bucket")
			}
			for key, value := range pairs {
				if err = bk.Put([]byte(key), value); err != nil {
					return errors.Wrap(err, "put")
				}
			}
			return nil
		}); err != nil {
			return errors.Wrap(err, "update")
		}
	}

	return nil
}

func (b *bolt) Namespaces() ([]string, error) {
	namespaces := make([]string, 0)
	if err := b.walk(func(path string) error {
		namespaces = append(namespaces, filepath.Base(path))
		return nil
	}); err != nil {
		return nil, errors.Wrap(err, "walk")
	}

	return namespaces, nil
}

func (b *bolt) walk(fn func(path string) error) error {
	if _, err := os.Stat(b.path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return filepath.Walk(b.path, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walk")
		}
		if info.IsDir() {
			return nil
		}

		return fn(path)
	})
}

func (b *bolt) Open(ns string) (storage.Storage, error) {
	return b.open(ns)
}

func (b *bolt) OpenReadOnly(ns string) (storage.Storage, error) {
	if ns == "" {
		return nil, errors.New("namespace is required")
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if db, ok := b.dbs[ns]; ok {
		return &readOnlyBoltKV{db: db, ns: []byte(ns)}, nil
	}
	if db, ok := b.roDBs[ns]; ok {
		return &readOnlyBoltKV{db: db, ns: []byte(ns)}, nil
	}

	dbPath := filepath.Join(b.path, ns)
	if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
		return emptyReadOnlyKV{}, nil
	}

	roOpts := *boltOptions
	roOpts.ReadOnly = true
	db, err := bbolt.Open(dbPath, 0o600, &roOpts)
	if err != nil {
		return nil, errors.Wrap(err, "open db read-only")
	}
	b.roDBs[ns] = db
	return &readOnlyBoltKV{db: db, ns: []byte(ns)}, nil
}

func (b *bolt) open(ns string) (*legacyKV, error) {
	if ns == "" {
		return nil, errors.New("namespace is required")
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if db, ok := b.dbs[ns]; ok {
		return &legacyKV{db: db, ns: []byte(ns)}, nil
	}
	// 同一进程从只读升级为读写时先关闭只读句柄，避免同进程持有只读锁阻挡读写打开。
	if ro, ok := b.roDBs[ns]; ok {
		_ = ro.Close()
		delete(b.roDBs, ns)
	}

	if err := os.MkdirAll(b.path, 0o755); err != nil {
		return nil, errors.Wrap(err, "create dir")
	}

	db, err := bbolt.Open(filepath.Join(b.path, ns), os.ModePerm, boltOptions)
	if err != nil {
		return nil, errors.Wrap(err, "open db")
	}
	if err = db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(ns))
		return err
	}); err != nil {
		_ = db.Close()
		return nil, errors.Wrap(err, "create bucket")
	}

	b.dbs[ns] = db

	return &legacyKV{db: db, ns: []byte(ns)}, nil
}

func (b *bolt) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	var err error
	for _, db := range b.roDBs {
		err = multierr.Append(err, db.Close())
	}
	clear(b.roDBs)
	for _, db := range b.dbs {
		err = multierr.Append(err, db.Close())
	}
	clear(b.dbs)

	return err
}
