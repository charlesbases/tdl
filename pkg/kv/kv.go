package kv

import (
	"context"
	"io"

	"github.com/go-faster/errors"

	"github.com/iyear/tdl/core/storage"
)

//go:generate go-enum --values --names --flag --nocase

// Driver
// ENUM(legacy, bolt, file)
type Driver string

const DriverTypeKey = "type"

var ErrReadOnly = errors.New("storage opened in read-only mode")

type Meta map[string]map[string][]byte // namespace, key, value

type Storage interface {
	Name() string
	MigrateTo() (Meta, error)
	MigrateFrom(Meta) error
	Namespaces() ([]string, error)
	Open(ns string) (storage.Storage, error)
	io.Closer
}

// ReadOnlyOpener opens a namespace without acquiring an exclusive write lock
// or creating missing database files on disk.
type ReadOnlyOpener interface {
	OpenReadOnly(ns string) (storage.Storage, error)
}

// OpenReadOnly opens ns in read-only mode when supported by the driver,
// falling back to Open otherwise.
func OpenReadOnly(s Storage, ns string) (storage.Storage, error) {
	if ro, ok := s.(ReadOnlyOpener); ok {
		return ro.OpenReadOnly(ns)
	}
	return s.Open(ns)
}

var drivers = map[Driver]func(map[string]any) (Storage, error){}

func register(name Driver, fn func(map[string]any) (Storage, error)) {
	drivers[name] = fn
}

func New(driver Driver, opts map[string]any) (Storage, error) {
	if fn, ok := drivers[driver]; ok {
		return fn(opts)
	}

	return nil, errors.Errorf("unsupported driver: %s", driver)
}

func NewWithMap(o map[string]string) (Storage, error) {
	driver, err := ParseDriver(o[DriverTypeKey])
	if err != nil {
		return nil, errors.Wrap(err, "parse driver")
	}

	opts := make(map[string]any)
	for k, v := range o {
		if k == DriverTypeKey {
			continue
		}

		opts[k] = v
	}

	return New(driver, opts)
}

type emptyReadOnlyKV struct{}

func (emptyReadOnlyKV) Get(context.Context, string) ([]byte, error) { return nil, storage.ErrNotFound }
func (emptyReadOnlyKV) Set(context.Context, string, []byte) error   { return ErrReadOnly }
func (emptyReadOnlyKV) Delete(context.Context, string) error        { return ErrReadOnly }
