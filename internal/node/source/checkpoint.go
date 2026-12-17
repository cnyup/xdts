package source

import (
	"context"
	"sync"
	"time"

	"xdts.io/mysql/internal/transport"
)

// MaintainCheckpoint coalesces durable checkpoint updates for capable leases.
// The caller must stop and wait before closing the lease or compacting itself.
// Stopping waits for an active compaction without cancelling its transport I/O.
func MaintainCheckpoint(ctx context.Context, publisher transport.Lease, name string, compact func(context.Context) error) (context.Context, func() error, bool) {
	return maintainCheckpoint(ctx, publisher, name, compact, time.Second)
}

func maintainCheckpoint(ctx context.Context, publisher transport.Lease, name string, compact func(context.Context) error, interval time.Duration) (context.Context, func() error, bool) {
	checkpoint, ok := publisher.(transport.CheckpointMaintenance)
	if !ok {
		return ctx, func() error { return nil }, false
	}
	workCtx, cancel := context.WithCancelCause(ctx)
	stop, done := make(chan struct{}), make(chan struct{})
	var failure error
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-workCtx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
			}
			// A stop and tick may become ready together. Do not begin another
			// compaction after the caller has requested the lifecycle handoff.
			select {
			case <-stop:
				return
			default:
			}
			if workCtx.Err() != nil {
				return
			}
			pending, err := checkpoint.CheckpointPending(workCtx, name)
			if err == nil && pending {
				err = compact(workCtx)
			}
			if err != nil {
				if workCtx.Err() == nil {
					failure = err
					cancel(err)
				}
				return
			}
		}
	}()
	var once sync.Once
	return workCtx, func() error {
		once.Do(func() { close(stop) })
		<-done
		cancel(context.Canceled)
		return failure
	}, true
}
