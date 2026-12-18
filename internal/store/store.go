// Package store persists independently owned runtime snapshots.
package store

import "context"

// Interface persists independently owned runtime snapshots.
// Implementations must not retain mutable references to saved values.
type Interface interface {
	Load(key string, value any) (bool, error)
	Save(key string, value any) error
	Close() error
}

// Item is one write in an atomic batch: Value is saved under Key, or Key is
// removed when Delete is set (a missing key succeeds).
type Item struct {
	Key    string
	Value  any
	Delete bool
}

// Transactor is optionally implemented by stores that can commit several
// snapshots atomically. Callers fall back to a single inline snapshot otherwise.
type Transactor interface {
	Apply(items []Item) error
}

// KeyRangeLister returns up to limit keys in lexical order in [start, end).
type KeyRangeLister interface {
	KeysInRange(ctx context.Context, start, end string, limit int) ([]string, error)
}
