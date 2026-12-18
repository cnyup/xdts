package stage

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Each worker owns at most one processor, including its database pool. The gate
// covers the full delivery so even overlapping callbacks cannot operate the
// same processor concurrently. An inline transform-to-load handoff already
// holds the gate.
type queueWorker struct {
	gate          chan struct{}
	closed        bool
	config        *runtimev1alpha1.PipelineConfig
	revision      uint64
	processor     Processor
	nextReceiptGC time.Time
}

// NewWorker scopes reuse to one subscription's lifetime. The parent executor
// remains available to start a replacement after the subscription stops.
func (e *Executor) NewWorker() *Executor {
	worker := *e
	worker.queue = &queueWorker{gate: make(chan struct{}, 1)}
	return &worker
}

// Close waits for the current delivery, then releases the compiled processor
// and its SQL handles. Subsequent callbacks are rejected.
func (e *Executor) Close() error {
	q := e.queue
	if q == nil {
		return nil
	}
	q.gate <- struct{}{}
	defer func() { <-q.gate }()
	q.closed = true
	return q.discard()
}

func (q *queueWorker) discard() error {
	p := q.processor
	q.processor, q.config = nil, nil
	if p != nil {
		return p.Close()
	}
	return nil
}

// processorFor reuses a processor only while its effective configuration matches.
//
// Compare the entire effective configuration as well as its revision.
// Replaying an archive or rotating credentials must invalidate old handles
// even if a data source id is reused.
func (e *Executor) processorFor(pc *runtimev1alpha1.PipelineConfig, revision uint64) (Processor, error) {
	q := e.queue
	if q == nil {
		return e.factory(pc.DeepCopy())
	}
	if q.processor != nil && revision == q.revision && proto.Equal(q.config, pc) {
		return q.processor, nil
	}
	if err := q.discard(); err != nil {
		return nil, err
	}
	processor, err := e.factory(pc.DeepCopy())
	if err != nil {
		return nil, err
	}
	q.processor, q.config, q.revision = processor, pc, revision
	return processor, nil
}

// Process serializes deliveries for a worker. An empty stage lets the serial
// worker handle both inline transforms and ordered loads. A dedicated
// transform worker accepts only windowed input.
func (e *Executor) Process(ctx context.Context, stage string, body []byte) error {
	if q := e.queue; q != nil {
		select {
		case q.gate <- struct{}{}:
			defer func() { <-q.gate }()
		case <-ctx.Done():
			return ctx.Err()
		}
		if q.closed {
			return errors.New("pipeline queue worker is closed")
		}
	}
	return e.process(ctx, stage, body)
}
