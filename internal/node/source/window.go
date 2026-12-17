package source

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/pkg/queue"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// Window is driven by a single selector. Admission and cursor advancement are
// ordered. Each extractor can publish to Transform as soon as its own work ends.
type Window struct {
	ctx       context.Context
	stop      context.CancelFunc
	fail      context.CancelCauseFunc
	jobs      *queue.Queue[extractJob]
	workers   sync.WaitGroup
	config    Config
	callbacks Callbacks
	control   *runtime.PipelineControl
	report    func(context.Context, Processor, *data.DataBatch, *telemetry.Metric) error
	flights   []flight
	bytes     int
}

type extractJob struct {
	batch    *data.DataBatch
	filtered uint64
	done     chan struct{}
}

type flight struct {
	id        string
	size      int
	done      <-chan struct{}
	committed func(context.Context) error
}

// NewWindow starts a fixed set of workers. The caller supplies the selector's
// cancel function so failures interrupt a reader even on an idle binlog.
func NewWindow(ctx context.Context, fail context.CancelCauseFunc, cfg Config, callbacks Callbacks, control *runtime.PipelineControl, report func(context.Context, Processor, *data.DataBatch, *telemetry.Metric) error) *Window {
	ctx, stop := context.WithCancel(ctx)
	if cfg.InflightBytes <= 0 {
		cfg.InflightBytes = DefaultInflightBytes
	}
	width := int(cfg.Pipeline.Pipeline.Parameters.Parallelism)
	w := &Window{ctx: ctx, stop: stop, fail: fail, config: cfg, callbacks: callbacks, control: control, report: report, jobs: queue.New[extractJob](width)}
	for range w.jobs.Cap() {
		w.workers.Go(w.run)
	}
	return w
}

// Close interrupts outstanding work and joins all processors. An uncommitted
// suffix remains recoverable from the selector's durable window.
func (w *Window) Close() {
	w.stop()
	w.jobs.Close()
	w.workers.Wait()
}

// Submit reserves a source-order slot before dispatch. A DDL is isolated on
// both sides, including during replay, so no mapping sees a future schema.
func (w *Window) Submit(ctx context.Context, batch *data.DataBatch, filtered uint64, committed func(context.Context) error) error {
	for _, f := range w.flights {
		if f.id == batch.Id {
			// Reopening a reader may repeat its initial checkpoint batch.
			return nil
		}
	}
	size := proto.Size(batch)
	if err := transport.ValidateMessageSize(size); err != nil {
		return newOversizeBatchError(batch, err)
	}
	ddl := len(batch.Events) != 0 && strings.EqualFold(batch.Events[0].Kind, "ddl")
	for len(w.flights) > 0 && (ddl || len(w.flights) >= w.jobs.Cap() || w.bytes+size > w.config.InflightBytes) {
		if err := w.await(ctx); err != nil {
			return err
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := context.Cause(w.ctx); err != nil {
		return err
	}
	owned := batch.DeepCopy()
	if owned.Stage != "transform" {
		owned.Stage = "extract"
	}
	// Once admission begins, a reader-only stop must not split reservation
	// from dispatch. Both operations are still fenced by the source lease.
	if err := w.callbacks.Reserve(w.ctx, owned, w.config.Revision, w.control); err != nil {
		return err
	}
	job := extractJob{batch: owned, filtered: filtered, done: make(chan struct{})}
	if err := w.jobs.PushWait(w.ctx, job); err != nil {
		return err
	}
	w.flights = append(w.flights, flight{id: batch.Id, size: size, done: job.done, committed: committed})
	w.bytes += size
	if ddl {
		return w.Drain(ctx)
	}
	return nil
}

func (w *Window) await(ctx context.Context) error {
	head := w.flights[0]
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-w.ctx.Done():
		return context.Cause(w.ctx)
	case <-head.done:
	}
	w.flights[0] = flight{}
	w.flights = w.flights[1:]
	w.bytes -= head.size
	if head.committed != nil {
		return head.committed(ctx)
	}
	return nil
}

// Drain waits for the ordered commit prefix and persists any scan cursors.
func (w *Window) Drain(ctx context.Context) error {
	for len(w.flights) > 0 {
		if err := w.await(ctx); err != nil {
			return err
		}
	}
	return context.Cause(w.ctx)
}

func (w *Window) run() {
	defer func() {
		if recover() != nil {
			slog.Error("extract worker panicked", slog.String("stack", string(debug.Stack())))
			w.fail(errors.New("extract worker panicked"))
		}
	}()
	var processor Processor
	for w.ctx.Err() == nil {
		select {
		case <-w.ctx.Done():
			return
		case <-w.jobs.NotEmpty():
		}
		job, ok := w.jobs.Pop()
		if !ok || w.ctx.Err() != nil {
			continue
		}
		if processor == nil && job.batch.Stage != "transform" && !needsArchive(job.batch, w.config.Revision) {
			var err error
			processor, err = w.config.Factory(w.config.Pipeline.DeepCopy())
			if err != nil {
				w.fail(err)
				return
			}
			defer processor.Close()
		}
		if err := w.execute(processor, job); err != nil {
			if w.ctx.Err() == nil {
				w.fail(err)
			}
			return
		}
		close(job.done)
	}
}

func (w *Window) execute(processor Processor, job extractJob) error {
	batch := job.batch
	if batch.Stage == "transform" {
		worker.Trace(w.ctx, batch, "extract", "replayed", time.Time{}, 0, nil, nil)
	} else {
		if needsArchive(batch, w.config.Revision) {
			archived, err := w.callbacks.openArchived(w.ctx, batch, w.config.Factory)
			if err != nil {
				return err
			}
			defer archived.Close()
			processor = archived
		}
		out, metric, err := worker.Extract(w.ctx, processor, batch)
		if err != nil {
			return err
		}
		if metric != nil {
			metric.LoopFiltered += job.filtered
		}
		out.Stage = "transform"
		if err := w.report(w.ctx, processor, out, metric); err != nil {
			return err
		}
		batch = out
	}
	wait, err := w.callbacks.Enqueue(w.ctx, batch, w.config.Revision, w.control)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithTimeout(w.ctx, 5*time.Minute)
	defer cancel()
	return wait(bounded)
}
