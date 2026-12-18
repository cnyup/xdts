package node

import (
	"context"
	"errors"
	"time"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/source"
	stagetask "xdts.io/mysql/internal/node/stage"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// lookupWorker returns the independent values copied by the runtime owner.
func (n *runtimeOwner) lookupWorker(ctx context.Context, pipeline string, revision uint64) (workermodel.View, error) {
	bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	result := n.submit(bounded, requestMessage{kind: "lookup", pipeline: pipeline, revision: revision})
	return workermodel.View{Config: result.cfg, Position: result.position, Pending: result.pending, Control: result.control, Window: result.window, ReplayHigh: result.replayHigh}, result.err
}

func (n *runtimeOwner) stageCallbacks() stagetask.Callbacks {
	var beforeLoad func(context.Context, *runtimev1alpha1.PipelineConfig) error
	if n.config.GetStorage().GetMysqlDSN() != "" {
		beforeLoad = func(ctx context.Context, pc *runtimev1alpha1.PipelineConfig) error {
			// Deliveries may use archived runtime configuration. Check the
			// exact revision that will write, as well as current ownership.
			if err := checkSharedLoadReceipts(pc); err != nil {
				return err
			}
			barrier, ok := n.store.(store.Barrierer)
			if !ok {
				return errors.New("shared load requires an ownership barrier")
			}
			return barrier.Barrier(ctx)
		}
	}
	return stagetask.Callbacks{
		BeforeLoad: beforeLoad,
		Lookup: func(ctx context.Context, pipeline string, revision uint64) (workermodel.View, error) {
			result := n.submit(ctx, requestMessage{kind: "stage-config", pipeline: pipeline, revision: revision})
			return result.viewForWorker(), result.err
		},
		Mirror: func(ctx context.Context, config *runtimev1alpha1.PipelineConfig, revision, generation uint64, leadership string) (*runtimev1alpha1.PipelineControl, error) {
			result := n.ensureControlMirror(ctx, config, revision, generation, leadership)
			return result.control, result.err
		},
		ReceiptCheckpoint: func(ctx context.Context, pipeline string) (stagetask.ReceiptCheckpoint, error) {
			result := n.submit(ctx, requestMessage{kind: "receipt-gc", pipeline: pipeline})
			return stagetask.ReceiptCheckpoint{Config: result.cfg, Revision: result.configRevision, Control: result.control, Completion: result.receiptCompletion}, result.err
		},
		ReadJournal: func(ctx context.Context, key string, ordered *datav1alpha1.DataBatch) (journal.Record, error) {
			bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			request := requestMessage{kind: "stage-lookup", stageKey: key}
			if ordered != nil {
				request.kind, request.batch = "ordered-lookup", orderedBatchIdentity(ordered)
			}
			result := n.submit(bounded, request)
			return result.stageRecord, result.err
		},
		CommitJournal: func(ctx context.Context, key string, record journal.Record, telemetry workermodel.Telemetry, ordered *datav1alpha1.DataBatch) (journal.Record, error) {
			bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			request := requestMessage{kind: "stage-save", stageKey: key, stageRecord: record, metric: telemetry.Metric, status: telemetry.Status}
			if ordered != nil {
				request.kind, request.batch = "ordered-save", orderedBatchIdentity(ordered)
			}
			result := n.submit(bounded, request)
			return result.stageRecord, result.err
		},
		ValidateLoad: func(ctx context.Context, batch *datav1alpha1.DataBatch) (bool, error) {
			bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			result := n.submit(bounded, requestMessage{kind: "load-check", batch: orderedBatchIdentity(batch)})
			return result.applied, result.err
		},
		ReportFailure: n.workerError,
	}
}

func (result responseMessage) viewForWorker() workermodel.View {
	return workermodel.View{Config: result.cfg, Position: result.position, Pending: result.pending, Control: result.control, Window: result.window, ReplayHigh: result.replayHigh}
}

func (n *runtimeOwner) sourceCallbacks() source.Callbacks {
	return source.Callbacks{
		Lookup: n.lookupWorker,
		Barrier: func(ctx context.Context, config *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease) (workermodel.View, error) {
			result := n.controlBarrier(ctx, config, revision, publisher)
			return result.viewForWorker(), result.err
		},
		Recover: func(ctx context.Context, config *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.CheckpointLease) (uint64, error) {
			return n.recoverCheckpoint(ctx, config, revision, publisher)
		},
		Compact: func(ctx context.Context, config *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.CheckpointLease, control *runtimev1alpha1.PipelineControl) error {
			return n.compactCheckpoint(ctx, config, revision, publisher, control)
		},
		Claim: n.claimSelector,
		Forward: func(ctx context.Context, batch *datav1alpha1.DataBatch, revision uint64, control *runtimev1alpha1.PipelineControl) error {
			bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			return n.submit(bounded, requestMessage{kind: "outbound", batch: batch, revision: revision, control: control}).err
		},
		Reserve: func(ctx context.Context, batch *datav1alpha1.DataBatch, revision uint64, control *runtimev1alpha1.PipelineControl) error {
			bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			return n.submit(bounded, requestMessage{kind: "window-reserve", batch: batch, revision: revision, control: control}).err
		},
		Enqueue: func(ctx context.Context, batch *datav1alpha1.DataBatch, revision uint64, control *runtimev1alpha1.PipelineControl) (func(context.Context) error, error) {
			completed, err := n.enqueueWindow(ctx, batch, revision, control)
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context) error {
				select {
				case result := <-completed:
					return result.err
				case <-ctx.Done():
					return ctx.Err()
				}
			}, nil
		},
		Telemetry: func(ctx context.Context, telemetry workermodel.Telemetry) error {
			bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			return n.submit(bounded, requestMessage{kind: "telemetry", metric: telemetry.Metric, status: telemetry.Status, control: telemetry.Control}).err
		},
		ReportFailure: n.workerError,
	}
}
