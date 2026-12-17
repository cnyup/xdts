package p2p

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/internal/transport/internal/subscription"
	"xdts.io/mysql/pkg/queue"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

var _ transport.PipelineSubscriber = (*Bus)(nil)

type peerSubscription struct {
	ctx         context.Context
	cancel      context.CancelFunc
	queue       string
	keys        []string
	concurrency int
	handler     transport.Delivery
	transforms  []transport.Delivery
	done        chan struct{}
	pollGate    chan struct{}
}

// Subscribe starts one ordered consumer and registers a direct peer route.
func (b *Bus) Subscribe(ctx context.Context, name string, keys []string, handler func(context.Context, []byte) error) error {
	return b.SubscribeConcurrent(ctx, name, keys, 1, handler)
}

// SubscribeConcurrent is used only for Manager reports, which carry their own
// generation and report ID. Node subscriptions keep one ordered poller.
func (b *Bus) SubscribeConcurrent(ctx context.Context, name string, keys []string, concurrency int, handler func(context.Context, []byte) error) error {
	if name == "" || len(name) > 180 || len(keys) == 0 || handler == nil || concurrency < 1 || concurrency > 64 || !b.principal.Manager && concurrency != 1 {
		return errInvalid
	}
	return b.subscribe(ctx, name, keys, concurrency, handler, nil)
}

// SubscribePipeline keeps one lease and one poller for a pipeline. Only this
// queue can dispatch windowed transforms to independent processors.
func (b *Bus) SubscribePipeline(ctx context.Context, pipeline string, serial transport.Delivery, transforms []transport.Delivery) error {
	if b.principal.Manager || !metav1.ValidID(pipeline) || serial == nil || len(transforms) < 2 || len(transforms) > 128 {
		return errInvalid
	}
	for _, handler := range transforms {
		if handler == nil {
			return errInvalid
		}
	}
	return b.subscribe(ctx, "pipeline."+pipeline, []string{iproto.PipelineDataRoute(pipeline)}, 1, serial, slices.Clone(transforms))
}

func (b *Bus) subscribe(ctx context.Context, name string, keys []string, concurrency int, handler transport.Delivery, transforms []transport.Delivery) error {
	b.lock.Lock()
	previous := b.subscriptions[name]
	b.lock.Unlock()
	if previous != nil {
		if previous.ctx.Err() == nil {
			return errors.New("P2P subscription is already registered")
		}
		bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		select {
		case <-previous.done:
		case <-bounded.Done():
			return bounded.Err()
		}
	}
	waiting := false
	for {
		err := b.ensureRegistered(ctx)
		if err == nil {
			break
		}
		if b.coordinator != nil || errors.Is(err, errInvalid) {
			return err
		}
		if !waiting {
			slog.Info("p2p node registration pending", slog.String("node_id", b.principal.ID), slog.String("reason", errorCode(err)))
			waiting = true
		}
		if !pause(ctx, time.Second) {
			return ctx.Err()
		}
		if b.ctx.Err() != nil {
			return transport.ErrClosed
		}
	}
	if _, err := b.call(ctx, coordinateRequest{Action: "subscribe", Queue: name, Keys: keys}); err != nil {
		return err
	}
	subCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(b.ctx, cancel)
	sub := &peerSubscription{ctx: subCtx, cancel: cancel, queue: name, keys: slices.Clone(keys), concurrency: concurrency, handler: handler, transforms: transforms, done: make(chan struct{}), pollGate: make(chan struct{}, 1)}
	b.lock.Lock()
	if b.closed || b.subscriptions[name] != nil {
		b.lock.Unlock()
		stop()
		cancel()
		return errors.New("P2P subscription is closed or already registered")
	}
	b.subscriptions[name] = sub
	b.workers.Add(1)
	b.lock.Unlock()
	go func() {
		defer b.workers.Done()
		defer stop()
		defer cancel()
		defer func() {
			bounded, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _ = b.call(bounded, coordinateRequest{Action: "unsubscribe", Queue: name})
			b.lock.Lock()
			delete(b.subscriptions, name)
			b.lock.Unlock()
			close(sub.done)
		}()
		b.runSubscription(sub)
	}()
	return nil
}

// SubscriptionDone returns the completion of the current subscription instance.
func (b *Bus) SubscriptionDone(name string) <-chan struct{} {
	b.lock.Lock()
	defer b.lock.Unlock()
	if sub := b.subscriptions[name]; sub != nil {
		return sub.done
	}
	done := make(chan struct{})
	close(done)
	return done
}

func (b *Bus) runSubscription(sub *peerSubscription) {
	for sub.ctx.Err() == nil {
		response, err := b.call(sub.ctx, coordinateRequest{Action: "queue-claim", Queue: sub.queue})
		if err != nil || !response.Owner {
			if !pause(sub.ctx, 500*time.Millisecond) {
				return
			}
			continue
		}
		if err := b.inbox.releaseForeignClaims(sub.ctx, sub.queue, response.Lease.ID); err != nil {
			if !pause(sub.ctx, time.Second) {
				return
			}
			continue
		}
		ctx, cancel := context.WithCancel(sub.ctx)
		var workers sync.WaitGroup
		workers.Go(func() {
			defer cancel()
			for pause(ctx, renewInterval) {
				bounded, stop := context.WithTimeout(ctx, 4*time.Second)
				reply, err := b.call(bounded, coordinateRequest{Action: "queue-claim", Queue: sub.queue})
				stop()
				if err != nil || !reply.Owner || reply.Lease != response.Lease {
					return
				}
			}
		})
		for range sub.concurrency {
			workers.Go(func() { b.consume(ctx, sub, response.Lease.ID) })
		}
		if slices.Contains(sub.keys, "control.#") {
			workers.Go(func() { b.consumeControls(ctx, sub.handler) })
		}
		<-ctx.Done()
		cancel()
		workers.Wait()
	}
}

// consume polls in order. A pipeline can hand off windowed transforms while its load worker retries.
// Permanent failures are logged and removed so they cannot stall the queue.
func (b *Bus) consume(ctx context.Context, sub *peerSubscription, fence string) {
	processor := subscription.New(ctx, b.config.RetryLimit, 100*time.Millisecond, sub.handler)
	// failures counts the rounds in a row in which this worker's delivery was not
	// accepted; it paces the next attempt and is reset by any delivery that is settled.
	failures := 0
	var transforms, serial *queue.Queue[inboxRow]
	var workers sync.WaitGroup
	var after uint64
	if len(sub.transforms) > 0 {
		// Keep the poller free to feed either stage while the other is busy.
		transforms = queue.New[inboxRow](len(sub.transforms))
		serial = queue.New[inboxRow](1)
		for _, handler := range sub.transforms {
			workers.Go(func() { b.runPipelineWorker(ctx, sub.queue, transforms, handler) })
		}
		workers.Go(func() { b.runPipelineWorker(ctx, sub.queue, serial, sub.handler) })
		defer workers.Wait()
	}
	// takeFailed is set while taking the next delivery keeps failing, to log it once.
	takeFailed := false
	for ctx.Err() == nil {
		// One poller claims the next durable delivery. Other workers remain
		// available for processing without each polling an empty SQL inbox.
		select {
		case sub.pollGate <- struct{}{}:
		case <-ctx.Done():
			return
		}
		if ctx.Err() != nil {
			<-sub.pollGate
			return
		}
		row, ok, err := b.inbox.take(ctx, sub.queue, sub.concurrency == 1, fence, after)
		if err != nil || !ok {
			if err != nil && !takeFailed && ctx.Err() == nil {
				slog.Warn("p2p delivery take failed", slog.String("queue", sub.queue), slog.Any("error", err))
			}
			takeFailed = err != nil
			running := pause(ctx, 100*time.Millisecond)
			<-sub.pollGate
			if !running {
				return
			}
			continue
		}
		takeFailed = false
		<-sub.pollGate
		if transforms != nil {
			lane := serial
			// Classification only. The handler authenticates the envelope and
			// independently verifies the stage before touching any database.
			if env, err := runtimev1alpha1.DecodeEnvelope(row.Body); err == nil && env.GetData().GetWindowed() && env.GetData().GetStage() == "transform" {
				lane = transforms
			}
			if err := lane.PushWait(ctx, row); err != nil {
				b.finishDelivery(ctx, sub.queue, row, false, finishAttemptTimeout)
				return
			}
			after = row.Sequence
			continue
		}
		if b.deliver(ctx, sub.queue, processor, row, failures) {
			failures = 0
			continue
		}
		b.finishDelivery(ctx, sub.queue, row, false, finishAttemptTimeout)
		failures++
		if !pause(ctx, deliveryRetryDelay(failures)) {
			return
		}
	}
}

// runPipelineWorker keeps each claim until it settles. The poller cannot reclaim a slow
// SQL operation even when its claim timestamp expires. On cancellation the
// next poller starts at the first unsettled row after these workers have joined.
func (b *Bus) runPipelineWorker(ctx context.Context, name string, jobs *queue.Queue[inboxRow], handler transport.Delivery) {
	processor := subscription.New(ctx, b.config.RetryLimit, 100*time.Millisecond, handler)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-jobs.NotEmpty():
		}
		row, ok := jobs.Pop()
		if !ok {
			continue
		}
		for failures := 0; !b.deliver(ctx, name, processor, row, failures); failures++ {
			if !pause(ctx, deliveryRetryDelay(failures+1)) {
				b.finishDelivery(ctx, name, row, false, finishAttemptTimeout)
				return
			}
		}
	}
}

// deliver returns true once the durable outcome has been recorded.
func (b *Bus) deliver(ctx context.Context, name string, processor *subscription.Processor, row inboxRow, failures int) bool {
	err := processor.ProcessWithRetry(row.Body)
	switch {
	case ctx.Err() != nil:
		return false
	case err == nil:
		b.finishDelivery(ctx, name, row, true, finishAttemptTimeout)
	case transport.IsPermanent(err):
		slog.Error("p2p delivery rejected", slog.String("queue", name), slog.Uint64("sequence", row.Sequence), slog.Any("error", err))
		b.discardDelivery(ctx, name, row, finishAttemptTimeout)
	default:
		slog.Warn("p2p delivery processing deferred", slog.String("queue", name), slog.Uint64("sequence", row.Sequence), slog.Int("failures", failures+1), slog.Any("error", err))
		return false
	}
	return true
}

// finishAttemptTimeout bounds one attempt to record the outcome of a delivery.
const finishAttemptTimeout = 5 * time.Second

// finishDelivery deletes accepted messages or releases rejected claims. Retry until the inbox
// records the result or the consumer stops, preserving delivery order across transient storage
// failures.
func (b *Bus) finishDelivery(ctx context.Context, queue string, row inboxRow, accepted bool, attemptTimeout time.Duration) {
	b.settleDelivery(ctx, queue, row, attemptTimeout, func(ctx context.Context) error { return b.inbox.finish(ctx, row, accepted) })
}

// discardDelivery removes a row that its handler rejected for good, with the same
// persistence as finishDelivery: it returns only once the removal is recorded, or once
// the consumer has stopped.
func (b *Bus) discardDelivery(ctx context.Context, queue string, row inboxRow, attemptTimeout time.Duration) {
	b.settleDelivery(ctx, queue, row, attemptTimeout, func(ctx context.Context) error { return b.inbox.discard(ctx, row) })
}

// settleDelivery runs settle, one bounded attempt at a time, until it is recorded.
func (b *Bus) settleDelivery(ctx context.Context, queue string, row inboxRow, attemptTimeout time.Duration, settle func(context.Context) error) {
	deferred := false
	for {
		bounded, cancel := context.WithTimeout(context.Background(), attemptTimeout)
		err := settle(bounded)
		cancel()
		// A row that no longer carries this claim was finished by an earlier attempt
		// that committed and still reported an error; there is nothing left to record.
		if err == nil || errors.Is(err, transport.ErrLeaseLost) {
			return
		}
		if !deferred {
			slog.Warn("p2p delivery finish deferred", slog.String("queue", queue), slog.Uint64("sequence", row.Sequence), slog.Any("error", err))
			deferred = true
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
}

// consumeControls isolates each fixed pipeline authority. One unreachable load
// node cannot delay another pipeline's barriers on this Node.
func (b *Bus) consumeControls(ctx context.Context, handler func(context.Context, []byte) error) {
	workers := map[string]context.CancelFunc{}
	var joined sync.WaitGroup
	defer joined.Wait()
	defer func() {
		for _, cancel := range workers {
			cancel()
		}
	}()
	for ctx.Err() == nil {
		self := b.network.self()
		for pipeline, cancel := range workers {
			if !slices.Contains(self.Pipelines, pipeline) {
				cancel()
				delete(workers, pipeline)
			}
		}
		for _, pipeline := range self.Pipelines {
			if workers[pipeline] != nil {
				continue
			}
			workerCtx, cancel := context.WithCancel(ctx)
			workers[pipeline] = cancel
			joined.Go(func() { b.consumePipelineControls(workerCtx, pipeline, handler) })
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
}

func (b *Bus) consumePipelineControls(ctx context.Context, pipeline string, handler func(context.Context, []byte) error) {
	processor := subscription.New(ctx, b.config.RetryLimit, 100*time.Millisecond, handler)
	reported := false
	var cursors map[string]uint64
	for ctx.Err() == nil {
		var err error
		cursors, err = b.inbox.cursors(ctx)
		if err == nil {
			break
		}
		slog.Warn("p2p control cursor read deferred")
		if !pause(ctx, time.Second) {
			return
		}
	}
	for ctx.Err() == nil {
		self := b.network.self()
		authority := self.Authorities[pipeline]
		// The authority pushes what it appends: a pass ends when the stream does, or at a record
		// that has to be tried again, and the next starts from the cursor that was saved. A pass
		// that failed to reach the authority is tried again soon; one that stopped at a record
		// waits longer, as the poll that preceded the stream did.
		var stopped bool
		if authority == b.principal.ID {
			stopped = b.pullLocalControls(ctx, processor, pipeline, cursors, &reported)
		} else {
			stopped = b.streamControls(ctx, processor, authority, pipeline, cursors, &reported)
		}
		delay := 200 * time.Millisecond
		if stopped {
			delay = time.Second
		}
		if !pause(ctx, delay) {
			return
		}
	}
}

// applyControls hands control records to the processor in order and saves the cursor
// of each once it has been dealt with. A record whose handler fails for good, see
// transport.Permanent, is dealt with by passing over it, so that it is not read again
// and the records behind it are not held up. It reports whether it stopped at a record
// that has to be tried again, or because the consumer is stopping. reported keeps a
// failure that repeats from being logged each time.
func (b *Bus) applyControls(ctx context.Context, processor *subscription.Processor, records []controlRecord, cursors map[string]uint64, reported *bool) (stopped bool) {
	for _, record := range records {
		err := processor.ProcessWithRetry(record.Body)
		if ctx.Err() != nil {
			return true
		}
		switch {
		case err == nil:
		case transport.IsPermanent(err):
			slog.Error("p2p control rejected", slog.String("pipeline_id", record.Pipeline), slog.Uint64("sequence", record.Sequence), slog.Any("error", err))
		default:
			if !*reported {
				slog.Warn("p2p control processing deferred", slog.String("pipeline_id", record.Pipeline), slog.Uint64("sequence", record.Sequence), slog.Any("error", err))
				*reported = true
			}
			return true
		}
		if err := b.inbox.saveCursor(ctx, record.Pipeline, record.Sequence); err != nil {
			return true
		}
		cursors[record.Pipeline] = record.Sequence
		*reported = false
	}
	return false
}

// InspectTopology reports peer registrations, inbox backlog and checkpoint
// history. No broker connection or queue declaration is involved.
func (b *Bus) InspectTopology(ctx context.Context, specs []transport.QueueSpec) ([]transport.QueueHealth, error) {
	if err := b.ensureRegistered(ctx); err != nil {
		return nil, err
	}
	response, err := b.call(ctx, coordinateRequest{Action: "inspect", Specs: specs})
	if err != nil {
		return nil, err
	}
	for index := range response.Health {
		if specs[index].Checkpoint {
			continue
		}
		count, err := b.inbox.count(ctx, specs[index].Name)
		if err != nil {
			return nil, err
		}
		response.Health[index].Messages = count
	}
	return response.Health, nil
}

// RestoreTopology re-registers local consumers; only a source lease may write a
// missing signed checkpoint baseline.
func (b *Bus) RestoreTopology(ctx context.Context, specs []transport.QueueSpec) error {
	if err := b.ensureRegistered(ctx); err != nil {
		return err
	}
	for _, spec := range specs {
		if spec.Checkpoint {
			continue
		}
		b.lock.Lock()
		sub := b.subscriptions[spec.Name]
		b.lock.Unlock()
		if sub == nil {
			return transport.ErrUnroutable
		}
		if _, err := b.call(ctx, coordinateRequest{Action: "subscribe", Queue: sub.queue, Keys: sub.keys}); err != nil {
			return err
		}
	}
	_, err := b.call(ctx, coordinateRequest{Action: "restore", Specs: specs})
	return err
}

// deliveryRetryDelay doubles from one second to a maximum of 30 seconds.
func deliveryRetryDelay(failures int) time.Duration {
	return min(time.Second<<min(max(failures-1, 0), 5), 30*time.Second)
}
