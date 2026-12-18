package store

import (
	"context"
	"errors"
	"strings"
)

// Scope gives one state owner a private key space within a shared transaction store.
type Scope struct {
	storage     Interface
	transaction Transactor
	prefix      string
}

func (s *Scope) key(key string) (string, error) {
	if !validScopedKey(key) || len(s.prefix)+len(key) > 512 {
		return "", errors.New("invalid scoped runtime key")
	}
	return s.prefix + key, nil
}

// Load reads an independently decoded value from this owner's key space.
func (s *Scope) Load(key string, value any) (bool, error) {
	key, err := s.key(key)
	if err != nil {
		return false, err
	}
	return s.storage.Load(key, value)
}

// KeysInRange limits both bounds to this owner's key space.
func (s *Scope) KeysInRange(ctx context.Context, start, end string, limit int) ([]string, error) {
	first, err := s.key(start)
	if err != nil {
		return nil, err
	}
	last, err := s.key(end)
	if err != nil {
		return nil, err
	}
	lister, ok := s.storage.(KeyRangeLister)
	if !ok {
		return nil, errors.New("runtime store does not support key ranges")
	}
	keys, err := lister.KeysInRange(ctx, first, last, limit)
	for i := range keys {
		keys[i] = strings.TrimPrefix(keys[i], s.prefix)
	}
	return keys, err
}

// Save commits one private document.
func (s *Scope) Save(key string, value any) error { return s.Apply([]Item{{Key: key, Value: value}}) }

// Apply commits a private write set atomically, validating all keys before writing.
func (s *Scope) Apply(items []Item) error {
	owned := make([]Item, len(items))
	for i, item := range items {
		key, err := s.key(item.Key)
		if err != nil {
			return err
		}
		owned[i] = Item{Key: key, Value: item.Value, Delete: item.Delete}
	}
	return s.transaction.Apply(owned)
}

// Delete removes only this owner's document.
func (s *Scope) Delete(key string) error { return s.Apply([]Item{{Key: key, Delete: true}}) }

// Close leaves the shared store open; its service owns the actual dependency.
func (s *Scope) Close() error { return nil }

// NewScope validates the namespace before it can be used by an independent owner.
func NewScope(storage Interface, prefix string) (*Scope, error) {
	if storage == nil || !validScopedKey(prefix) {
		return nil, errors.New("invalid runtime store scope")
	}
	transaction, ok := storage.(Transactor)
	if !ok {
		return nil, errors.New("scoped runtime store requires atomic transactions")
	}
	return &Scope{storage: storage, transaction: transaction, prefix: prefix + "/"}, nil
}

func validScopedKey(key string) bool {
	if strings.TrimSpace(key) != key || key == "" || strings.HasPrefix(key, "/") {
		return false
	}
	for part := range strings.SplitSeq(key, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return len(key) <= 512
}
