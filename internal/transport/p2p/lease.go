package p2p

import (
	"context"
	"errors"
	"time"

	"xdts.io/mysql/internal/transport"
)

type lease struct {
	bus     *Bus
	ctx     context.Context
	token   leaseToken
	gate    chan struct{}
	through map[string]uint64
}

// WithLease acquires a database-fenced source session. Renewal failure cancels
// the callback; neither a connection retry nor a late process can revive it.
func (b *Bus) WithLease(ctx context.Context, name string, callback func(context.Context, transport.Lease) error) error {
	if name == "" || len(name) > 180 || callback == nil {
		return errInvalid
	}
	b.lock.Lock()
	if b.closed {
		b.lock.Unlock()
		return transport.ErrClosed
	}
	b.workers.Add(1)
	b.lock.Unlock()
	defer b.workers.Done()
	leaseCtx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(b.ctx, func() { cancel(transport.ErrClosed) })
	defer stop()
	defer cancel(transport.ErrLeaseLost)
	id, err := newSecret()
	if err != nil {
		return err
	}
	if err := b.ensureRegistered(leaseCtx); err != nil {
		return err
	}
	var token leaseToken
	for {
		response, err := b.call(leaseCtx, coordinateRequest{Action: "acquire", Lease: leaseToken{Name: name, ID: id}})
		if err == nil {
			token = response.Lease
			break
		}
		if !errors.Is(err, transport.ErrLeaseHeld) {
			return err
		}
		if !pause(leaseCtx, 500*time.Millisecond) {
			return context.Cause(leaseCtx)
		}
	}
	l := &lease{bus: b, ctx: leaseCtx, token: token, gate: make(chan struct{}, 1), through: map[string]uint64{}}
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		for pause(leaseCtx, renewInterval) {
			bounded, stop := context.WithTimeout(leaseCtx, 4*time.Second)
			_, err := b.call(bounded, coordinateRequest{Action: "renew", Lease: token})
			stop()
			if err != nil {
				cancel(transport.ErrLeaseLost)
				return
			}
		}
	}()
	defer func() {
		cancel(transport.ErrLeaseLost)
		<-renewed
		// Do not release while an admitted operation can still write a prefix.
		l.gate <- struct{}{}
		defer func() { <-l.gate }()
		bounded, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_, _ = b.call(bounded, coordinateRequest{Action: "release", Lease: token})
	}()
	err = callback(leaseCtx, l)
	if leaseCtx.Err() != nil {
		return context.Cause(leaseCtx)
	}
	return err
}

func (l *lease) operation(ctx context.Context, callback func(context.Context) error) error {
	if err := l.ctx.Err(); err != nil {
		return context.Cause(l.ctx)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.ctx.Done():
		return context.Cause(l.ctx)
	case l.gate <- struct{}{}:
	}
	defer func() { <-l.gate }()
	if l.ctx.Err() != nil {
		return context.Cause(l.ctx)
	}
	bounded, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.ctx, cancel)
	defer stop()
	defer cancel()
	return callback(bounded)
}

// PublishBudget is the budget of the bus the lease publishes through.
func (l *lease) PublishBudget(size int) time.Duration { return l.bus.PublishBudget(size) }

// Publish validates the source lease both when routing and at peer admission.
func (l *lease) Publish(ctx context.Context, route string, body []byte) error {
	if err := transport.ValidateMessageSize(len(body)); err != nil {
		return err
	}
	return l.operation(ctx, func(ctx context.Context) error { return l.bus.publish(ctx, route, body, l.token) })
}

// Recover reads the complete baseline and un-compacted journal prefix.
func (l *lease) Recover(ctx context.Context, name string) ([][]byte, error) {
	return l.recover(ctx, name, nil)
}

// RecoverThrough includes exactly marker and excludes all later control records.
func (l *lease) RecoverThrough(ctx context.Context, name string, marker []byte) ([][]byte, error) {
	if len(marker) == 0 {
		return nil, errInvalid
	}
	return l.recover(ctx, name, marker)
}

func (l *lease) recover(ctx context.Context, name string, marker []byte) ([][]byte, error) {
	var records [][]byte
	err := l.operation(ctx, func(ctx context.Context) error {
		recovered, through, err := l.recoverPages(ctx, name, marker)
		if err != nil {
			return err
		}
		l.through[name] = through
		records = recovered
		return nil
	})
	return records, err
}

// recoverPageBytes limits the control records returned in one recovery response.
const recoverPageBytes = 4 << 20

// recoverPages reads a journal in sequence and returns its final compaction boundary.
func (l *lease) recoverPages(ctx context.Context, name string, marker []byte) ([][]byte, uint64, error) {
	request := coordinateRequest{Action: "recover", Name: name, Lease: l.token, Marker: marker, PageBytes: recoverPageBytes}
	var records [][]byte
	for {
		response, err := l.bus.call(ctx, request)
		if err != nil {
			return nil, 0, err
		}
		for _, record := range response.Records {
			records = append(records, record.Body)
		}
		if !response.More {
			return records, response.Through, nil
		}
		// A page that does not move forward would be asked for again forever.
		if response.Through <= request.After {
			return nil, 0, errInvalid
		}
		request.After = response.Through
	}
}

// Compact atomically installs a signed baseline and releases only the recovered
// prefix. Later COMMIT records and live readers' barriers stay available.
func (l *lease) Compact(ctx context.Context, name string, body []byte) error {
	if err := transport.ValidateMessageSize(len(body)); err != nil {
		return err
	}
	return l.operation(ctx, func(ctx context.Context) error {
		through, known := l.through[name]
		if !known {
			return errInvalid
		}
		_, err := l.bus.call(ctx, coordinateRequest{Action: "compact", Name: name, Lease: l.token, Body: body, Through: through})
		return err
	})
}

// CheckpointPending avoids full recovery when the persisted baseline is current.
func (l *lease) CheckpointPending(ctx context.Context, name string) (bool, error) {
	var pending bool
	err := l.operation(ctx, func(ctx context.Context) error {
		response, err := l.bus.call(ctx, coordinateRequest{Action: "pending", Name: name, Lease: l.token})
		pending = response.Pending
		return err
	})
	return pending, err
}

var _ transport.CheckpointMaintenance = (*lease)(nil)
