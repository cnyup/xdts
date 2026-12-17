package source

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (w *Worker) runSelected(ctx context.Context, publisher transport.Lease) (resultErr error) {
	pc, revision := iproto.CloneMessage(w.config), w.revision
	drainOnly := !strings.EqualFold(pc.Channel.Status, "START")
	factoryConfig := pc.DeepCopy()
	processor, err := w.factory(factoryConfig)
	if err != nil {
		return err
	}
	defer processor.Close()
	checkpoint, retained := publisher.(transport.CheckpointLease)
	var generationFloor uint64
	if retained {
		generationFloor, err = w.callbacks.Recover(ctx, pc, revision, checkpoint)
		if err != nil {
			return err
		}
	}
	lookup, err := w.callbacks.Lookup(ctx, pc.Pipeline.Id, revision)
	if publisher != nil {
		lookup, err = w.callbacks.Barrier(ctx, pc, revision, publisher)
	}
	if err != nil {
		return err
	}
	start := iproto.CloneMessage(lookup.Position)
	if lookup.Control.Initialized {
		start = iproto.CloneMessage(lookup.Control.Position)
	}
	if start.File == "" && start.Gtid == "" {
		start = iproto.CloneMessage(pc.Pipeline.Parameters.StartPosition)
	}
	if (pc.Pipeline.CheckpointInitialized || drainOnly) && !lookup.Control.Initialized {
		return errors.New("trusted pipeline checkpoint is missing; explicit reset or full sync is required")
	}
	if drainOnly && !validDrainPosition(lookup.Control.Position) {
		return errors.New("stopped pipeline drain requires a trusted source position")
	}
	if drainOnly && lookup.Pending.Id == "" && len(lookup.Window) == 0 {
		return nil
	}
	if publisher != nil {
		if start.File == "" && start.Gtid == "" {
			start, err = processor.CurrentPosition(ctx)
			if err != nil {
				return err
			}
		}
		generationFloor = max(generationFloor, lookup.Control.Generation)
		control, claimErr := w.callbacks.Claim(ctx, pc, revision, publisher, start, generationFloor)
		if claimErr != nil {
			return claimErr
		}
		lookup, err = w.callbacks.Lookup(ctx, pc.Pipeline.Id, revision)
		if err != nil {
			return err
		}
		lookup.Control = iproto.CloneMessage(control)
		start = iproto.CloneMessage(control.Position)
	}
	if err = processor.SetReplayWindow(lookup.ReplayHigh); err != nil {
		return err
	}
	ctx, cancelSource := context.WithCancelCause(ctx)
	defer cancelSource(nil)
	ctx, stopCheckpoint, maintained := MaintainCheckpoint(ctx, publisher, pc.Pipeline.Id, func(checkpointCtx context.Context) error {
		return w.callbacks.Compact(checkpointCtx, pc, revision, checkpoint, lookup.Control)
	})
	defer func() {
		if err := stopCheckpoint(); err != nil {
			resultErr = err
		}
	}()
	if !drainOnly {
		if err := w.callbacks.Telemetry(ctx, worker.Telemetry{Control: lookup.Control, Metric: &telemetryv1alpha1.Metric{PipelineId: pc.Pipeline.Id, Stage: "select"}, Status: &telemetryv1alpha1.NodeStatus{PipelineId: pc.Pipeline.Id, Stage: "select", Status: "running", Position: start}}); err != nil {
			return err
		}
	}
	// A key command interrupts the binlog read without canceling work that
	// already owns a slot. A lease loss or shutdown still cancels both.
	readCtx, stopReading := context.WithCancel(ctx)
	defer stopReading()
	if w.readContext != nil {
		unregister := context.AfterFunc(w.readContext, stopReading)
		defer unregister()
	}
	if drainOnly || publisher == nil || pc.Pipeline.Parameters.Parallelism <= 1 {
		forward := func(workCtx context.Context, batch *datav1alpha1.DataBatch) error {
			batch, err := w.extract(workCtx, processor, batch, lookup.Control)
			if err != nil {
				return err
			}
			err = w.callbacks.Forward(workCtx, batch, revision, lookup.Control)
			if err == nil && retained && !maintained {
				err = w.callbacks.Compact(workCtx, pc, revision, checkpoint, lookup.Control)
			}
			return err
		}
		if drainOnly {
			pending := lookup.Window
			if len(pending) == 0 && lookup.Pending.Id != "" {
				pending = []*datav1alpha1.DataBatch{lookup.Pending}
			}
			for _, batch := range pending {
				if err := forward(ctx, batch); err != nil {
					return err
				}
			}
			return nil // Stopping never starts a new snapshot or binlog read.
		}
		return processor.RunSourceWithPending(readCtx, start, lookup.Pending, forward)
	}
	window := NewWindow(ctx, cancelSource, Config{Pipeline: pc, Revision: revision, Factory: w.factory, InflightBytes: w.inflightBytes}, w.callbacks, lookup.Control,
		func(ctx context.Context, processor Processor, batch *datav1alpha1.DataBatch, metric *telemetryv1alpha1.Metric) error {
			return w.reportExtract(ctx, processor, batch, metric, lookup.Control)
		})
	defer func() {
		window.Close()
		if cause := context.Cause(ctx); cause != nil {
			resultErr = cause
		}
	}()
	var committed func(context.Context) error
	if retained && !maintained {
		committed = func(ctx context.Context) error {
			return w.callbacks.Compact(ctx, pc, revision, checkpoint, lookup.Control)
		}
	}
	emit := func(workCtx context.Context, batch *datav1alpha1.DataBatch) error {
		var filtered uint64
		if reader, ok := processor.(interface{ TakeLoopFiltered() uint64 }); ok {
			filtered = reader.TakeLoopFiltered()
		}
		return window.Submit(workCtx, batch, filtered, committed)
	}
	// Re-emit every locally retained original batch before reading a later source
	// position. A replacement with an empty runtime store instead re-reads the shared checkpoint.
	pending := lookup.Window
	if len(pending) == 0 && lookup.Pending.Id != "" {
		pending = []*datav1alpha1.DataBatch{lookup.Pending}
	}
	for _, batch := range pending {
		if err := emit(ctx, batch); err != nil {
			return err
		}
		start = iproto.CloneMessage(batch.Position)
	}
	lookup.Window, lookup.Pending = nil, nil
	err = processor.RunSourceWithPending(readCtx, start, &datav1alpha1.DataBatch{}, emit)
	if err != nil && readCtx.Err() == nil {
		return err
	}
	return window.Drain(ctx)
}

// extract executes the source-side processor before the batch enters the
// pipeline queue. A retained batch marked transform already passed Extract and
// must not run the Lua processor twice after a restart.
func (w *Worker) extract(ctx context.Context, processor Processor, batch *datav1alpha1.DataBatch, control *runtimev1alpha1.PipelineControl) (*datav1alpha1.DataBatch, error) {
	if err := transport.ValidateMessageSize(proto.Size(batch)); err != nil {
		worker.Trace(ctx, batch, "extract", "failed", time.Time{}, 1, nil, err)
		return nil, newOversizeBatchError(batch, err)
	}
	if batch.Stage == "transform" {
		worker.Trace(ctx, batch, "extract", "replayed", time.Time{}, 0, nil, nil)
		return batch, nil
	}
	if needsArchive(batch, w.revision) {
		archived, err := w.callbacks.openArchived(ctx, batch, w.factory)
		if err != nil {
			return nil, err
		}
		defer archived.Close()
		processor = archived
	}
	batch = batch.DeepCopy()
	batch.Stage = "extract"
	output, metric, err := worker.Extract(ctx, processor, batch)
	if err != nil {
		return nil, err
	}
	output.Stage = "transform"
	return output, w.reportExtract(ctx, processor, output, metric, control)
}

// A raw reservation can survive a configuration change, including a switch
// to serial draining. Its Lua program must match the downstream mapping.
func needsArchive(batch *datav1alpha1.DataBatch, revision uint64) bool {
	return batch.Windowed && batch.Stage == "extract" && batch.Revision != 0 && batch.Revision != revision
}

func (cb Callbacks) openArchived(ctx context.Context, batch *datav1alpha1.DataBatch, factory func(*runtimev1alpha1.PipelineConfig) (Processor, error)) (Processor, error) {
	view, err := cb.Lookup(ctx, batch.PipelineId, batch.Revision)
	if err != nil {
		return nil, err
	}
	return factory(view.Config.DeepCopy())
}

func (w *Worker) sampleDue() bool {
	w.gapMu.Lock()
	defer w.gapMu.Unlock()
	now := time.Now()
	if now.Before(w.nextGap) {
		return false
	}
	w.nextGap = now.Add(10 * time.Second)
	return true
}

func (w *Worker) reportExtract(ctx context.Context, processor Processor, batch *datav1alpha1.DataBatch, metric *telemetryv1alpha1.Metric, control *runtimev1alpha1.PipelineControl) error {
	// Sample the durable ACK, not the position of this uncommitted batch.
	if metric != nil && batch.Position.GetGtid() != "" && w.sampleDue() {
		sample, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		if view, lookupErr := w.callbacks.Lookup(sample, batch.PipelineId, w.revision); lookupErr == nil {
			committed := view.Position.GetGtid()
			if view.Control.GetInitialized() {
				committed = view.Control.GetPosition().GetGtid()
			}
			if head, headErr := processor.CurrentPosition(sample); headErr == nil {
				metric.PositionGap, metric.HasPositionGap = engine.PositionGap(head.GetGtid(), committed)
			}
		}
		cancel()
	}
	return w.callbacks.Telemetry(ctx, worker.Telemetry{Control: control, Metric: metric, Status: &telemetryv1alpha1.NodeStatus{PipelineId: batch.PipelineId, Stage: "extract", Status: "running", Position: batch.Position}})
}

func validDrainPosition(position *corev1alpha1.Position) bool {
	if position.GetFile() != "" && (len(position.GetFile()) >= 256 || strings.ContainsAny(position.GetFile(), "/\\\x00") || position.GetOffset() < 4) {
		return false
	}
	if position.GetGtid() != "" {
		_, err := mysql.ParseGTIDSet("mysql", position.GetGtid())
		return err == nil
	}
	return position.GetFile() != ""
}
