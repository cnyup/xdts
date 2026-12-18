package stage

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/database"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	ReceiptGCIdlePoll        = time.Second
	receiptGCInterval        = 5 * time.Second
	receiptGCBacklogInterval = 250 * time.Millisecond
)

type receiptCollector interface {
	CollectAtomicReceipts(context.Context, *runtimev1alpha1.PipelineControl) (bool, error)
}

type commandReceiptCollector interface {
	CollectAtomicCommandReceipts(context.Context, *runtimev1alpha1.PipelineControl, *runtimev1alpha1.PipelineControl) (bool, error)
}

func ReceiptGCEnabled(config *runtimev1alpha1.PipelineConfig) bool {
	return slices.ContainsFunc(config.GetPairs(), func(pair *runtimev1alpha1.PairConfig) bool {
		return database.AtomicReceiptGCEnabled(pair.GetTarget())
	})
}

func CommandReceiptGCEnabled(config *runtimev1alpha1.PipelineConfig) bool {
	return slices.ContainsFunc(config.GetPairs(), func(pair *runtimev1alpha1.PairConfig) bool {
		return database.AtomicCommandReceiptGCEnabled(pair.GetTarget())
	})
}

func hasAtomicReceipts(config *runtimev1alpha1.PipelineConfig) bool {
	return slices.ContainsFunc(config.GetPairs(), func(pair *runtimev1alpha1.PairConfig) bool {
		return pair.GetTarget().GetProperties()[database.AtomicReceiptSchemaProperty] != ""
	})
}

// MaintainReceipts skips a busy loader. Both collection and DML run under the same gate.
func (e *Executor) MaintainReceipts(ctx context.Context, pipeline string) {
	q := e.queue
	if q == nil {
		return
	}
	select {
	case q.gate <- struct{}{}:
		defer func() { <-q.gate }()
	default:
		return
	}
	if !q.closed {
		e.collectReceipts(ctx, pipeline)
	}
}

func (e *Executor) collectReceipts(ctx context.Context, pipeline string) {
	q := e.queue
	if q == nil || ctx.Err() != nil || time.Now().Before(q.nextReceiptGC) || e.callbacks.ReceiptCheckpoint == nil {
		return
	}
	interval := receiptGCInterval
	defer func() { q.nextReceiptGC = time.Now().Add(interval) }()
	bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	state, err := e.callbacks.ReceiptCheckpoint(bounded, pipeline)
	if err == nil && (!state.Control.GetInitialized() || state.Control.GetGeneration() == 0 || !ReceiptGCEnabled(state.Config)) {
		return
	}
	if err == nil {
		processor := q.processor
		if processor == nil || !proto.Equal(q.config, state.Config) {
			processor, err = e.processorFor(state.Config, state.Revision)
		}
		if err == nil {
			var more bool
			more, err = collectReceiptPages(bounded, processor, state)
			if more && err == nil {
				interval = receiptGCBacklogInterval
			}
		}
	}
	if err != nil && ctx.Err() == nil {
		slog.Warn("atomic receipts not collected", slog.String("pipeline_id", pipeline), slog.Any("error", err))
	}
}

func collectReceiptPages(ctx context.Context, processor Processor, state ReceiptCheckpoint) (bool, error) {
	var more bool
	var err error
	if collector, ok := processor.(receiptCollector); ok {
		more, err = collector.CollectAtomicReceipts(ctx, state.Control)
	}
	if collector, ok := processor.(commandReceiptCollector); ok && CommandReceiptGCEnabled(state.Config) && ctx.Err() == nil {
		taskMore, taskErr := collector.CollectAtomicCommandReceipts(ctx, state.Control, state.Completion)
		return more || taskMore, errors.Join(err, taskErr)
	}
	return more, err
}
