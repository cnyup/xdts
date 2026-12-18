package stage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// attemptTimeout bounds one transform/load attempt within transientBudget.
	attemptTimeout = 2 * time.Minute
	// transientBackoffMin and transientBackoffMax shape the wait between retries
	// of a transient target failure (database restart, lost connection).
	transientBackoffMin = time.Second
	transientBackoffMax = 30 * time.Second
	// transientBudget bounds transient retries within one callback. The durable
	// inbox retains an unsuccessful delivery for a later callback.
	transientBudget = 15 * time.Minute
	// failureNoticeTimeout bounds the best-effort failure notice to the source owner.
	failureNoticeTimeout = 10 * time.Second
)

// notifyLoadFailure tells the source owner of a leased window that the target
// gave up on batch, so the owner re-emits it at once instead of waiting for its
// window deadline. It is best effort: the window deadline remains the fallback.
func (e *Executor) notifyLoadFailure(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, batch *datav1alpha1.DataBatch) {
	if batch.Generation == 0 {
		return
	}
	control := &runtimev1alpha1.PipelineControl{Id: metav1.NewID(), Kind: iproto.ControlCommitFailed, PipelineId: batch.PipelineId, Epoch: batch.Epoch, Generation: batch.Generation, Leadership: batch.Leadership, Position: batch.Position, SourceId: worker.SourceID(pc), BatchId: batch.Id, Initialized: true, WindowSequence: batch.WindowSequence}
	job, err := e.encoder.Build(runtimev1alpha1.KindControl, batch.PipelineId, batch.Revision, control, iproto.ControlRoute(batch.PipelineId), pc.Token, batch.Id)
	if err == nil {
		noticeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureNoticeTimeout)
		defer cancel()
		err = e.sender.PublishJobs(noticeCtx, []journal.Publication{job})
	}
	if err != nil {
		slog.Warn("target failure notice not published", slog.String("pipeline_id", batch.PipelineId), slog.String("batch_id", batch.Id), slog.Any("error", err))
	}
}

// retire lets the processor go of what it keeps of the batches that the checkpoint has passed. The
// batch that is being loaded does not depend on it, so a failure is told and goes no further: the
// next batch does it again.
func (e *Executor) retire(ctx context.Context, processor Processor, checkpoint *runtimev1alpha1.PipelineControl, batch *datav1alpha1.DataBatch) {
	retirer, ok := processor.(Retirer)
	if !ok {
		return
	}
	bounded, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	if err := retirer.Retire(bounded, checkpoint); err != nil && ctx.Err() == nil {
		slog.Warn("load records not retired", slog.String("pipeline_id", batch.PipelineId), slog.String("batch_id", batch.Id), slog.Any("error", err))
	}
}

// process authenticates, executes, persists and publishes one Pipeline data delivery.
// A delivery that is malformed, or whose signature fails against the configuration
// of its own revision, is rejected with a permanent error: redelivering it cannot
// change the outcome, and the pipeline's ordered queue must not wait on it.
func (e *Executor) process(ctx context.Context, requiredStage string, body []byte) (resultErr error) {
	envelope, err := runtimev1alpha1.DecodeEnvelope(body)
	if err != nil {
		return transport.Permanent(err)
	}
	if envelope.Kind != runtimev1alpha1.KindData {
		return transport.Permanent(errors.New("pipeline queue received non-data message"))
	}
	// A dedicated transform worker must never reach inline Load.
	batch := envelope.GetData()
	stage := batch.GetStage()
	ordered := batch.GetWindowSequence() != 0
	localLoad := requiredStage == "ordered-load"
	if localLoad != (ordered && stage == "load") || localLoad && envelope.NodeId != e.nodeID {
		return transport.Permanent(errors.New("invalid ordered load delivery"))
	}
	if !localLoad && requiredStage != "" && (requiredStage != stage || stage == "transform" && !batch.Windowed) {
		return transport.Permanent(errors.New("invalid pipeline worker assignment"))
	}
	if stage != "transform" && stage != "load" {
		return transport.Permanent(errors.New("invalid target stage"))
	}
	lookup, err := e.callbacks.Lookup(ctx, envelope.PipelineId, envelope.Revision)
	if err != nil {
		return err
	}
	pc := iproto.CloneMessage(lookup.Config)
	if !envelope.Verify(pc.Token) {
		return transport.Permanent(errors.New("invalid pipeline data authentication"))
	}
	if ordered && (!pc.TargetOrdered || !batch.Windowed || batch.Generation == 0 || stage == "transform" && batch.Origin != envelope.NodeId) {
		return transport.Permanent(errors.New("invalid target-ordered batch"))
	}
	current, err := e.callbacks.Lookup(ctx, envelope.PipelineId, 0)
	if err != nil {
		return err
	}
	if !slices.Contains(Nodes(current.Config, stage), e.nodeID) {
		return errors.New("node is not assigned to target pipeline")
	}
	senders := pc.Pipeline.SelectNodes
	if stage == "load" {
		senders = pc.Pipeline.LoadNodes
	}
	currentSenders := current.Config.Pipeline.SelectNodes
	if stage == "load" {
		currentSenders = current.Config.Pipeline.LoadNodes
	}
	windowLoader := stage == "load" && batch.Windowed && batch.Origin == envelope.NodeId && (slices.Contains(pc.Pipeline.SelectNodes, envelope.NodeId) || slices.Contains(current.Config.Pipeline.SelectNodes, envelope.NodeId))
	if !windowLoader && !slices.Contains(senders, envelope.NodeId) && !slices.Contains(currentSenders, envelope.NodeId) {
		return errors.New("sender is not assigned to pipeline data path")
	}
	if !metav1.ValidID(batch.Id) || batch.PipelineId != envelope.PipelineId || batch.Revision != envelope.Revision || !metav1.ValidID(batch.Origin) {
		return transport.Permanent(errors.New("invalid pipeline batch identity"))
	}
	attempts := 0
	var metric = &telemetryv1alpha1.Metric{}
	defer func() {
		if resultErr != nil {
			e.callbacks.ReportFailure(ctx, batch.PipelineId, stage, resultErr, worker.Failure{Revision: batch.Revision, BatchID: batch.Id, SourceID: worker.SourceID(pc), Position: batch.Position, Attempts: attempts, EventCount: len(batch.Events), Metric: metric})
		}
	}()
	if batch.Epoch != current.Config.Pipeline.Parameters.PositionEpoch {
		return nil
	}
	if batch.Generation == 0 && current.Control.Generation > 0 {
		return nil
	}
	// A prepared Load and an ordered Transform with a sufficiently recent
	// mirror can proceed locally. The owner validates their fence again when
	// selecting the next Load or admitting the Transform output.
	checkpoint := current.Control
	if batch.Generation > 0 && !localLoad && (!ordered || !checkpoint.Initialized || checkpoint.Generation < batch.Generation) {
		barrier, err := e.callbacks.Mirror(ctx, pc, batch.Revision, batch.Generation, batch.Leadership)
		if err != nil {
			return err
		}
		checkpoint = barrier
	}
	if batch.Generation > 0 && (checkpoint.Generation != batch.Generation || checkpoint.Leadership != batch.Leadership || checkpoint.Epoch != batch.Epoch) {
		return nil
	}
	if ordered && batch.WindowSequence <= checkpoint.WindowSequence {
		if batch.WindowSequence == checkpoint.WindowSequence && batch.Id != checkpoint.BatchId {
			return transport.Permanent(errors.New("ordered batch conflicts with committed sequence"))
		}
		return nil
	}
	if localLoad {
		ready, err := e.callbacks.ValidateLoad(ctx, batch)
		if err != nil || !ready {
			return err
		}
	}
	journalKey := Key(batch, stage)
	var orderedTransform *datav1alpha1.DataBatch
	if ordered && stage == "transform" {
		orderedTransform = batch
	}
	saved, err := e.callbacks.ReadJournal(ctx, journalKey, orderedTransform)
	if err != nil {
		return err
	}
	if len(saved.Jobs) > 0 {
		worker.Trace(ctx, batch, stage, "replayed", time.Time{}, 0, nil, nil)
		return e.finishJobs(ctx, stage, batch, saved.Jobs)
	}
	if stage == "load" && ReceiptGCEnabled(current.Config) {
		e.collectReceipts(ctx, batch.PipelineId)
	}
	processor, err := e.processorFor(pc, batch.Revision)
	if err != nil {
		return err
	}
	if e.queue == nil {
		defer processor.Close()
	}
	if stage == "load" {
		e.retire(ctx, processor, checkpoint, batch)
	}
	checkLoad := localLoad || stage == "load" && batch.Generation > 0 && (hasAtomicReceipts(pc) || hasAtomicReceipts(current.Config))
	var output *datav1alpha1.DataBatch
	permanent, transient := 0, 0
	transientDeadline := time.Now().Add(transientBudget)
	for {
		attempts++
		start := time.Now()
		worker.Trace(ctx, batch, stage, "started", start, attempts, nil, nil)
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, attemptTimeout)
		if checkLoad {
			ready, validationErr := e.callbacks.ValidateLoad(attemptCtx, batch)
			if validationErr != nil || !ready {
				cancelAttempt()
				return validationErr
			}
		}
		switch stage {
		case "transform":
			output, metric, err = processor.TransformBatch(attemptCtx, batch)
		case "load":
			if e.callbacks.BeforeLoad != nil {
				err = e.callbacks.BeforeLoad(attemptCtx, pc)
				if err != nil {
					cancelAttempt()
					return err
				}
			}
			metric, err = processor.LoadBatch(attemptCtx, batch)
		}
		cancelAttempt()
		if stage == "transform" && err == nil && output == nil {
			err = errors.New("processor returned an empty batch")
			worker.Trace(ctx, batch, stage, "failed", start, attempts, metric, err)
			return err
		}
		worker.Trace(ctx, batch, stage, "completed", start, attempts, metric, err)
		if err == nil || ctx.Err() != nil {
			break
		}
		var delay time.Duration
		code := engine.Classify(err)
		if code == engine.CodeDeadlock {
			if attempts > 1 {
				break
			}
			delay = 100 * time.Millisecond
		} else if engine.IsTransient(err) && time.Now().Before(transientDeadline) {
			// A restarting database or a dropped connection clears on its own, so
			// it never spends the retry budget and never discards the delivery;
			// the load gate keeps later writes behind this batch during recovery.
			delay = transientBackoff(transient)
			transient++
			slog.Warn("target transient failure, retrying",
				slog.String("pipeline_id", batch.PipelineId), slog.String("stage", stage), slog.String("batch_id", batch.Id),
				slog.Int("attempt", attempts), slog.Duration("delay", delay), slog.String("error_code", string(code)))
		} else {
			if code != engine.CodeUnknown || permanent >= int(pc.Pipeline.Parameters.RetryLimit) {
				break
			}
			delay = min(time.Duration(1<<min(permanent, 4))*100*time.Millisecond, 2*time.Second)
			permanent++
		}
		if !sleepContext(ctx, delay) {
			err = ctx.Err()
			break
		}
	}
	if err != nil {
		if stage == "load" && ctx.Err() == nil {
			e.notifyLoadFailure(ctx, pc, batch)
		}
		return err
	}
	jobs := make([]journal.Publication, 0, 2)
	add := func(kind, route string, payload proto.Message) error {
		job, err := e.encoder.Build(kind, batch.PipelineId, batch.Revision, payload, route, pc.Token, batch.Id)
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		return nil
	}
	if stage == "transform" {
		output.Stage = "load"
		route := iproto.PipelineDataRoute(batch.PipelineId)
		if batch.Windowed && !ordered {
			output.Stage = "ready"
			route = iproto.NodeRoute(batch.Origin, "prepared")
		}
		if err = add(runtimev1alpha1.KindData, route, output); err != nil {
			return err
		}
	} else {
		control := &runtimev1alpha1.PipelineControl{Id: metav1.NewID(), Kind: "COMMIT", PipelineId: batch.PipelineId, Epoch: batch.Epoch, Generation: batch.Generation, Leadership: batch.Leadership, Position: batch.Position, SourceId: worker.SourceID(pc), BatchId: batch.Id, Initialized: true, WindowSequence: batch.WindowSequence}
		if err = add(runtimev1alpha1.KindControl, iproto.ControlRoute(batch.PipelineId), control); err != nil {
			return err
		}
		if batch.Generation == 0 {
			if err = add(runtimev1alpha1.KindDataAck, iproto.NodeRoute(batch.Origin, runtimev1alpha1.KindDataAck), &runtimev1alpha1.Ack{Id: batch.Id, Revision: batch.Revision, Success: true, Position: batch.Position}); err != nil {
				return err
			}
		}
	}
	status := "running"
	if strings.EqualFold(current.Config.Channel.Status, "STOP") {
		status = "stopped"
	} else if strings.EqualFold(current.Config.Channel.Status, "PAUSE") {
		status = "paused"
	}
	saveStarted := time.Now()
	record := journal.Record{Jobs: jobs, At: time.Now().UTC()}
	telemetry := worker.Telemetry{Metric: metric, Status: &telemetryv1alpha1.NodeStatus{PipelineId: batch.PipelineId, Stage: stage, Status: status, Position: batch.Position}}
	savedResult, err := e.callbacks.CommitJournal(ctx, journalKey, record, telemetry, orderedTransform)
	if err != nil {
		worker.Trace(ctx, batch, stage+"_journal", "failed", saveStarted, attempts, nil, err)
		return err
	}
	// Concurrent redelivery may already have committed another result for
	// this key. Publish the first persisted output, never a recomputed value.
	if err = e.finishJobs(ctx, stage, batch, savedResult.Jobs); err != nil {
		return err
	}
	return nil
}

// finishJobs keeps a serial transform-to-load handoff inside the current
// ordered consumer. Re-enqueuing its output while retaining the input can
// deadlock a full inbox. The durable stage journal remains the retry authority.
func (e *Executor) finishJobs(ctx context.Context, stage string, batch *datav1alpha1.DataBatch, jobs []journal.Publication) error {
	for _, job := range jobs {
		if stage == "transform" && job.Route == iproto.PipelineDataRoute(batch.PipelineId) {
			if batch.WindowSequence != 0 {
				continue
			}
			if err := e.process(ctx, "load", job.Body); err != nil {
				return err
			}
		} else if err := e.sender.PublishJobs(ctx, []journal.Publication{job}); err != nil {
			return err
		}
	}
	return nil
}

// Nodes identifies the node assigned to a logical pipeline stage. Extract is
// still source-owned for control/status validation; target execution accepts
// only transform and load from the Pipeline data queue.
func Nodes(pc *runtimev1alpha1.PipelineConfig, stage string) []string {
	if stage == "extract" {
		return pc.Pipeline.ExtractNodes
	}
	return pc.Pipeline.LoadNodes
}

// transientBackoff doubles from transientBackoffMin up to transientBackoffMax.
func transientBackoff(retries int) time.Duration {
	return min(transientBackoffMin<<min(retries, 6), transientBackoffMax)
}

// sleepContext waits for delay and reports false when ctx ends first.
func sleepContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Key identifies a stage output in the durable journal.
func Key(batch *datav1alpha1.DataBatch, stage string) string {
	return fmt.Sprintf("%s/%d/%d/%s/%s", batch.PipelineId, batch.Epoch, batch.Generation, batch.Id, stage)
}
