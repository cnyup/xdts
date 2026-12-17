package store

import (
	"context"
	"errors"
)

// ErrOwnershipLost indicates that the active database instance is no longer usable.
var ErrOwnershipLost = errors.New("manager database ownership was lost")

// OwnershipChecker reports whether the backing database is considered usable.
// Request paths call it, so an implementation answers from state it already
// holds and never waits for the database. It reports an error only for a failure
// that has lasted, because callers react by taking the whole instance out of
// service.
type OwnershipChecker interface {
	CheckOwnership(context.Context) error
}
