package subscription

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"xdts.io/mysql/internal/transport"
)

// Processor outlives channel recovery. A transport may promote a new
// delivery stream while the previous SQL callback is still finishing locally.
// Serializing those callbacks here preserves the subscription's source order.
type Processor struct {
	ctx     context.Context
	gate    chan struct{}
	limit   int
	delay   time.Duration
	handler func(context.Context, []byte) error
}

// ProcessSerialized holds the callback gate until delivery processing finishes.
func (p *Processor) ProcessSerialized(body []byte) error {
	select {
	case <-p.ctx.Done():
		return p.ctx.Err()
	case p.gate <- struct{}{}:
	}
	defer func() { <-p.gate }()
	if err := p.ctx.Err(); err != nil {
		return err
	}
	err := p.ProcessWithRetry(body)
	if p.ctx.Err() != nil {
		return p.ctx.Err()
	}
	return err
}

// ProcessWithRetry retries the same delivery in place, preserving queue order.
// A handler must honor ctx and make its side effects idempotent across redelivery.
// A failure the handler marked with transport.Permanent is not retried: it would
// repeat exactly, and the delivery would only hold up those behind it. It is returned
// as it is, still marked, for the consumer to act on.
func (p *Processor) ProcessWithRetry(body []byte) error {
	for attempt := 0; ; attempt++ {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		err := p.invokeCallback(append([]byte(nil), body...))
		if err == nil {
			// A canceled consumer no longer owns the delivery, even if its
			// handler completed concurrently with shutdown. Leave it unacked.
			return p.ctx.Err()
		}
		if transport.IsPermanent(err) {
			return err
		}
		if attempt >= p.limit {
			return fmt.Errorf("message processing retry limit reached: %w", err)
		}
		timer := time.NewTimer(min(p.delay*time.Duration(1<<min(attempt, 6)), 5*time.Second))
		select {
		case <-p.ctx.Done():
			timer.Stop()
			return p.ctx.Err()
		case <-timer.C:
		}
	}
}

// invokeCallback runs the handler and turns its panic into an error. A panic is not
// marked permanent: it is a defect of this node rather than of the delivery, and a
// later build may handle the same delivery. What it was and where it happened is
// logged here, because the stack is gone once the deferred function has returned.
func (p *Processor) invokeCallback(body []byte) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error("message handler panicked", slog.Any("panic", recovered), slog.String("stack", string(debug.Stack())))
			err = fmt.Errorf("message handler panicked: %v", recovered)
		}
	}()
	return p.handler(p.ctx, body)
}

// New creates a callback processor with an independently owned serialization gate.
func New(ctx context.Context, limit int, delay time.Duration, handler func(context.Context, []byte) error) *Processor {
	return &Processor{ctx: ctx, gate: make(chan struct{}, 1), limit: limit, delay: delay, handler: handler}
}
