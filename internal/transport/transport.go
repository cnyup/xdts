// Package transport defines peer-independent message delivery and ownership contracts.
package transport

import (
	"context"
	"errors"
	"time"
)

// Bus publishes and subscribes to independently owned message bodies.
type Bus interface {
	Publish(context.Context, string, []byte) error
	Subscribe(context.Context, string, []string, func(context.Context, []byte) error) error
	Close() error
}

// Delivery handles one durable inbox item.
type Delivery = func(context.Context, []byte) error

// PipelineSubscriber has a single ordered consumer for loads and inline
// deliveries. Only windowed transformations may run on separate workers.
// SubscriptionDone joins all workers before a replacement takes over.
type PipelineSubscriber interface {
	SubscriptionLifetimes
	SubscribePipeline(ctx context.Context, pipeline string, serial Delivery, transforms []Delivery) error
}

// Budgeter reports how long one publication may take, so that a caller bounding a
// publication uses the limit of the transport it publishes through instead of a
// number of its own. Both Bus and Lease implementations may provide it.
type Budgeter interface {
	// PublishBudget returns the longest time a publication of size bytes may take.
	PublishBudget(size int) time.Duration
}

// SubscriptionLifetimes lets a worker join the actual callback and registration
// shutdown before starting a replacement for the same logical subscription.
type SubscriptionLifetimes interface{ SubscriptionDone(string) <-chan struct{} }

// LifecycleBus reports a terminal transport failure to its service owner.
type LifecycleBus interface{ Done() <-chan struct{} }

// Report is an immutable signed report handed to the node-local durable spool.
type Report struct {
	Route string
	Body  []byte
}

// ReportSpool atomically accepts reports and replays one committed prefix.
// ReplayReports returns whether a nonempty prefix was sent successfully.
type ReportSpool interface {
	PublishReports(context.Context, []Report) error
	ReplayReports(context.Context) (bool, error)
}

// Lease publishes through the session which owns a fenced logical lease.
// Publications fail after that lease expires; implementations must never recover it.
type Lease interface {
	Publish(context.Context, string, []byte) error
}

// CheckpointLease retains signed control snapshots across owners. Recover includes earlier
// reads until Compact confirms a replacement baseline. Compact does not broadcast or discard
// later publications. Each single-word checkpoint name admits one recovering lease at a time.
type CheckpointLease interface {
	Lease
	Recover(context.Context, string) ([][]byte, error)
	Compact(context.Context, string, []byte) error
}

// CheckpointMaintenance supports coalesced persistence. RecoverThrough includes
// the exact published marker and excludes later records from its ACK prefix.
type CheckpointMaintenance interface {
	CheckpointLease
	CheckpointPending(context.Context, string) (bool, error)
	RecoverThrough(context.Context, string, []byte) ([][]byte, error)
}

// LeaseBus runs an operation while its publishing session owns a logical lease.
// The callback must honor its context and return before WithLease can finish.
type LeaseBus interface {
	WithLease(context.Context, string, func(context.Context, Lease) error) error
}

// ErrClosed indicates that the message bus is no longer available.
var ErrClosed = errors.New("message bus is closed")

// ErrUnroutable indicates that no queue accepted a mandatory publication.
var ErrUnroutable = errors.New("message has no live recipient")

// ErrNack indicates that a recipient rejected a publication.
var ErrNack = errors.New("peer rejected publication")

// ErrLeaseLost indicates that the publishing session lost its lease.
var ErrLeaseLost = errors.New("lease ownership was lost")

// ErrLeaseHeld indicates that another publishing session owns the lease.
var ErrLeaseHeld = errors.New("lease is held by another session")

// ErrUnavailable indicates that a peer or coordinator could not be reached or did
// not answer. It is a failure of the infrastructure, not of the request: a later
// attempt can succeed, so callers that retry must not count it against the request.
var ErrUnavailable = errors.New("transport peer is unavailable")

// permanentError wraps a failure that redelivering the same message cannot cure.
type permanentError struct{ err error }

// Error returns the permanent delivery failure message.
func (e *permanentError) Error() string { return e.err.Error() }

// Unwrap returns the underlying error.
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks a message-specific error as non-retryable. Missing configuration and
// temporary peer failures must remain retryable. Nil and already marked errors pass through
// unchanged.
func Permanent(err error) error {
	if err == nil || IsPermanent(err) {
		return err
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err, or an error it wraps, was marked by Permanent.
func IsPermanent(err error) bool {
	var permanent *permanentError
	return errors.As(err, &permanent)
}
