package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"

	"github.com/gotd/td/telegram/peers"

	"github.com/iyear/tdl/core/storage/keygen"
)

type Peers struct {
	kv Storage

	mu              sync.RWMutex
	byKey           map[peers.Key]peers.Value
	rawByKey        map[peers.Key][]byte
	byPhone         map[string]peers.Key
	rawByPhone      map[string][]byte
	hasContactsHash bool
	contactsHash    int64
}

func NewPeers(kv Storage) peers.Storage {
	return &Peers{
		kv:         kv,
		byKey:      make(map[peers.Key]peers.Value),
		rawByKey:   make(map[peers.Key][]byte),
		byPhone:    make(map[string]peers.Key),
		rawByPhone: make(map[string][]byte),
	}
}

func (p *Peers) Save(ctx context.Context, key peers.Key, value peers.Value) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}

	p.mu.RLock()
	if existing, ok := p.rawByKey[key]; ok && bytes.Equal(existing, raw) {
		p.mu.RUnlock()
		return nil
	}
	p.mu.RUnlock()

	if err := p.kv.Set(ctx, p.key(key), raw); err != nil {
		return err
	}

	p.mu.Lock()
	p.byKey[key] = value
	p.rawByKey[key] = raw
	p.mu.Unlock()
	return nil
}

func (p *Peers) Find(ctx context.Context, key peers.Key) (peers.Value, bool, error) {
	p.mu.RLock()
	if value, ok := p.byKey[key]; ok {
		p.mu.RUnlock()
		return value, true, nil
	}
	p.mu.RUnlock()

	data, err := p.kv.Get(ctx, p.key(key))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return peers.Value{}, false, nil
		}
		return peers.Value{}, false, err
	}

	var value peers.Value
	if err = json.Unmarshal(data, &value); err != nil {
		return peers.Value{}, false, err
	}

	p.mu.Lock()
	p.byKey[key] = value
	p.rawByKey[key] = bytes.Clone(data)
	p.mu.Unlock()

	return value, true, nil
}

func (p *Peers) SavePhone(ctx context.Context, phone string, _key peers.Key) error {
	raw, err := json.Marshal(_key)
	if err != nil {
		return err
	}

	p.mu.RLock()
	if existing, ok := p.rawByPhone[phone]; ok && bytes.Equal(existing, raw) {
		p.mu.RUnlock()
		return nil
	}
	p.mu.RUnlock()

	if err := p.kv.Set(ctx, p.phoneKey(phone), raw); err != nil {
		return err
	}

	p.mu.Lock()
	p.byPhone[phone] = _key
	p.rawByPhone[phone] = raw
	p.mu.Unlock()
	return nil
}

func (p *Peers) FindPhone(ctx context.Context, phone string) (peers.Key, peers.Value, bool, error) {
	p.mu.RLock()
	_key, ok := p.byPhone[phone]
	p.mu.RUnlock()

	if !ok {
		data, err := p.kv.Get(ctx, p.phoneKey(phone))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return peers.Key{}, peers.Value{}, false, nil
			}
			return peers.Key{}, peers.Value{}, false, err
		}

		if err = json.Unmarshal(data, &_key); err != nil {
			return peers.Key{}, peers.Value{}, false, err
		}

		p.mu.Lock()
		p.byPhone[phone] = _key
		p.rawByPhone[phone] = bytes.Clone(data)
		p.mu.Unlock()
	}

	value, found, err := p.Find(ctx, _key)
	if err != nil {
		return peers.Key{}, peers.Value{}, false, err
	}

	return _key, value, found, nil
}

func (p *Peers) GetContactsHash(ctx context.Context) (int64, error) {
	p.mu.RLock()
	if p.hasContactsHash {
		hash := p.contactsHash
		p.mu.RUnlock()
		return hash, nil
	}
	p.mu.RUnlock()

	data, err := p.kv.Get(ctx, p.contactsKey())
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return 0, nil
		}
		return 0, err
	}

	hash, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil {
		return 0, err
	}

	p.mu.Lock()
	p.contactsHash = hash
	p.hasContactsHash = true
	p.mu.Unlock()
	return hash, nil
}

func (p *Peers) SaveContactsHash(ctx context.Context, hash int64) error {
	p.mu.RLock()
	if p.hasContactsHash && p.contactsHash == hash {
		p.mu.RUnlock()
		return nil
	}
	p.mu.RUnlock()

	if err := p.kv.Set(ctx, p.contactsKey(), []byte(strconv.FormatInt(hash, 10))); err != nil {
		return err
	}

	p.mu.Lock()
	p.contactsHash = hash
	p.hasContactsHash = true
	p.mu.Unlock()
	return nil
}

func (p *Peers) key(key peers.Key) string {
	return keygen.New("peers", "key", key.Prefix, strconv.FormatInt(key.ID, 10))
}

func (p *Peers) phoneKey(phone string) string {
	return keygen.New("peers", "phone", phone)
}

func (p *Peers) contactsKey() string {
	return keygen.New("peers", "contacts", "hash")
}
