package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-faster/errors"
	"github.com/mitchellh/mapstructure"

	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/validator"
)

func init() {
	register(DriverFile, newFile)
}

type file struct {
	path string
	mu   sync.Mutex
}

func newFile(opts map[string]any) (Storage, error) {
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

	return &file{path: o.Path}, nil
}

func (f *file) Name() string {
	return DriverFile.String()
}

func (f *file) MigrateTo() (Meta, error) {
	meta, err := f.read()
	if err != nil {
		return nil, errors.Wrap(err, "read")
	}
	return meta, nil
}

func (f *file) MigrateFrom(meta Meta) error {
	return f.write(meta)
}

func (f *file) Namespaces() ([]string, error) {
	pairs, err := f.read()
	if err != nil {
		return nil, errors.Wrap(err, "read")
	}

	namespaces := make([]string, 0, len(pairs))
	for ns := range pairs {
		namespaces = append(namespaces, ns)
	}

	return namespaces, nil
}

func (f *file) Open(ns string) (storage.Storage, error) {
	if ns == "" {
		return nil, errors.New("namespace is required")
	}

	read, err := f.read()
	if err != nil {
		return nil, errors.Wrap(err, "read")
	}

	if _, ok := read[ns]; !ok {
		read[ns] = make(map[string][]byte)
		if err = f.write(read); err != nil {
			return nil, errors.Wrap(err, "write")
		}
	}

	return &fileKV{f: f, ns: ns}, nil
}

func (f *file) OpenReadOnly(ns string) (storage.Storage, error) {
	if ns == "" {
		return nil, errors.New("namespace is required")
	}
	if _, err := os.Stat(f.path); errors.Is(err, os.ErrNotExist) {
		return emptyReadOnlyKV{}, nil
	}
	return &fileKV{f: f, ns: ns, readOnly: true}, nil
}

func (f *file) Close() error {
	return nil
}

func (f *file) read() (map[string]map[string][]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	raw, err := os.ReadFile(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]map[string][]byte), nil
		}
		return nil, err
	}

	m := make(map[string]map[string][]byte)
	if len(bytes.TrimSpace(raw)) == 0 {
		return m, nil
	}
	if err = json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}

	return m, nil
}

func (f *file) write(m map[string]map[string][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(f.path), 0o755); err != nil {
		return err
	}

	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}

	return os.WriteFile(f.path, raw, 0o644)
}

type fileKV struct {
	f        *file
	ns       string
	readOnly bool
}

func (f *fileKV) Get(_ context.Context, key string) ([]byte, error) {
	m, err := f.f.read()
	if err != nil {
		return nil, errors.Wrap(err, "read")
	}

	if v, ok := m[f.ns][key]; ok {
		return bytes.Clone(v), nil
	}
	return nil, storage.ErrNotFound
}

func (f *fileKV) Set(_ context.Context, key string, value []byte) error {
	if f.readOnly {
		return ErrReadOnly
	}
	m, err := f.f.read()
	if err != nil {
		return errors.Wrap(err, "read")
	}
	if m[f.ns] == nil {
		m[f.ns] = make(map[string][]byte)
	}
	m[f.ns][key] = bytes.Clone(value)

	return f.f.write(m)
}

func (f *fileKV) Delete(_ context.Context, key string) error {
	if f.readOnly {
		return ErrReadOnly
	}
	m, err := f.f.read()
	if err != nil {
		return errors.Wrap(err, "read")
	}

	delete(m[f.ns], key)

	return f.f.write(m)
}
