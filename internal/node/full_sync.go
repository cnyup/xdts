package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/source"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const maxFullSyncBatches = 1_000_000

// maxFullSyncAttempts bounds how many times a streaming full sync is rescanned
// after transient failures before the command is failed.
const maxFullSyncAttempts = 3

// errFullSyncConflictPolicy fails a streaming full sync whose pipeline cannot
// load a replayed row twice. It is permanent: rescanning cannot cure it.
var errFullSyncConflictPolicy = errors.New("streaming full sync requires conflict policy UPSERT")

// FullSyncManifest records the scan position and the last committed batch.
// +k8s:deepcopy-gen=true
type FullSyncManifest struct {
	ReportedAt time.Time              `json:"reported_at"`
	CommandID  string                 `json:"command_id"`
	PipelineID string                 `json:"pipeline_id"`
	AttemptID  string                 `json:"attempt_id"`
	Revision   uint64                 `json:"revision"`
	Epoch      uint64                 `json:"epoch"`
	Position   *corev1alpha1.Position `json:"position"`
	// High is the executed GTID set read once the last table was scanned; the
	// incremental stream replays (Position, High] as a rewritten window.
	High string `json:"high,omitempty"`
	// Fingerprint identifies the source tables the scan was planned over and
	// Cursor is where the last committed batch ended. Both are set by a
	// segmented scan; a STREAMING manifest without a fingerprint is not resumable.
	Fingerprint string                            `json:"fingerprint,omitempty"`
	Cursor      *engine.SegmentCursor             `json:"cursor,omitempty"`
	Progress    *runtimev1alpha1.FullSyncProgress `json:"progress"`
}

func (n *runtimeOwner) validateFullSyncState() error {
	for id, state := range n.state.FullSync {
		cmd, exists := n.state.Commands[id]
		pc, assigned := n.pipeline(state.PipelineID, 0)
		progress := iproto.CloneMessage(state.Progress)
		if !exists || !assigned || id != state.CommandID || cmd.PipelineId != state.PipelineID || !isFullSync(cmd.Action) || cmd.Status != "running" || !metav1.ValidID(state.AttemptID) || progress.Attempt == 0 || progress.TotalBatches > maxFullSyncBatches || progress.CompletedBatches > progress.TotalBatches || progress.LoadedRows > progress.ScannedRows || state.Epoch != pc.Pipeline.Parameters.PositionEpoch {
			return errors.New("invalid persisted full sync ownership or progress")
		}
		if progress.Stage != "STREAMING" {
			return errors.New("invalid persisted full sync stage")
		}
	}
	return nil
}

func (n *runtimeOwner) handleFullSyncRequest(ctx context.Context, request requestMessage) bool {
	if !strings.HasPrefix(request.kind, "full-sync-") {
		return false
	}
	id := request.command.Id
	state, exists := n.state.FullSync[id]
	state.Progress = iproto.CloneMessage(state.Progress)
	state.Position = iproto.CloneMessage(state.Position)
	request.fullSync.Progress = iproto.CloneMessage(request.fullSync.Progress)
	cmd, known := n.state.Commands[id]
	if !known || !isFullSync(cmd.Action) || cmd.Status != "running" {
		request.respond(responseMessage{err: errors.New("full sync command is no longer running")})
		return true
	}
	pc, found := n.pipeline(cmd.PipelineId, 0)
	if !found || strings.EqualFold(pc.Channel.Status, "START") || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) || !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "BINLOG") {
		request.respond(responseMessage{err: errors.New("full sync requires an assigned paused or stopped BINLOG pipeline")})
		return true
	}
	var err error
	switch request.kind {
	case "full-sync-lookup":
		request.respond(responseMessage{fullSync: state})
		return true
	case "full-sync-begin":
		if state.Progress.Attempt == ^uint64(0) {
			err = errors.New("full sync scan attempt exhausted")
			break
		}
		// The batch a predecessor left in flight is dropped: the new attempt
		// publishes different batch IDs and would otherwise be refused.
		n.discardFullSyncBatch(cmd.PipelineId, id)
		attempt := state.Progress.Attempt + 1
		if n.acceptsRevision(cmd.PipelineId, state.Revision) && state.resumable(exists, id, cmd.PipelineId, state.Revision, pc.Pipeline.Parameters.PositionEpoch) {
			// The baseline, fingerprint, cursor and counters stay; only the
			// attempt identity changes, because batch IDs are per attempt.
			state.AttemptID = metav1.NewID()
			state.Progress.Attempt = attempt
			state.Progress.Stage = "STREAMING"
		} else {
			state = FullSyncManifest{CommandID: id, PipelineID: cmd.PipelineId, AttemptID: metav1.NewID(), Revision: n.state.Config.Revision, Epoch: pc.Pipeline.Parameters.PositionEpoch, Progress: &runtimev1alpha1.FullSyncProgress{Stage: "STREAMING", Attempt: attempt}}
		}
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-restart":
		if !exists || state.Progress.Stage != "STREAMING" || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		// The saved baseline or cursor cannot be used any more: forget the job
		// and let the next attempt start a new one. Rows already loaded stay
		// valid under UPSERT.
		n.discardFullSyncBatch(cmd.PipelineId, id)
		state = FullSyncManifest{CommandID: id, PipelineID: cmd.PipelineId, AttemptID: state.AttemptID, Revision: state.Revision, Epoch: state.Epoch, Progress: &runtimev1alpha1.FullSyncProgress{Stage: "STREAMING", Attempt: state.Progress.Attempt}}
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-started":
		if !exists || state.Progress.Stage != "STREAMING" || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		if request.fullSync.Position.GetFile() == "" && request.fullSync.Position.GetGtid() == "" {
			err = errors.New("full sync snapshot position is empty")
			break
		}
		if state.Position.GetFile() != "" || state.Position.GetGtid() != "" {
			// A resumed job keeps the baseline of its first run.
			if !state.Position.Equal(request.fullSync.Position) || state.Fingerprint != request.fullSync.Fingerprint {
				err = errors.New("full sync baseline does not match the saved job")
			}
			break
		}
		if request.fullSync.Fingerprint == "" {
			err = errors.New("full sync table fingerprint is empty")
			break
		}
		state.Position = iproto.CloneMessage(request.fullSync.Position)
		state.Fingerprint = request.fullSync.Fingerprint
		state.Progress.EstimatedRows = request.fullSync.Progress.EstimatedRows
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-emitted":
		if !exists || state.Progress.Stage != "STREAMING" || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		// A parallel scan saves the cursor of its oldest committed batch while
		// younger batches of the same command stay in the window, so Pending then
		// points at one of them; the flight already proved the older commit.
		windowed := false
		if entries := n.state.Windows[cmd.PipelineId]; len(entries) > 0 {
			windowed = entries[0].Batch.FullSyncId == id
		}
		if _, pending := n.state.Pending[cmd.PipelineId]; pending && !windowed {
			err = errors.New("full sync batch is not yet committed")
			break
		}
		rows := request.fullSync.Progress.ScannedRows
		if state.Progress.TotalBatches >= maxFullSyncBatches || rows > ^uint64(0)-state.Progress.ScannedRows {
			err = errors.New("full sync exceeds one million batch limit")
			break
		}
		if !validSegmentAdvance(state.Cursor, request.fullSync.Cursor) {
			err = errors.New("full sync cursor did not advance in order")
			break
		}
		state.Cursor = request.fullSync.Cursor.DeepCopy()
		// Streaming scans and loads in lockstep: a batch counts as scanned and
		// loaded together once the target has committed it.
		state.Progress.TotalBatches++
		state.Progress.CompletedBatches++
		state.Progress.ScannedRows += rows
		state.Progress.LoadedRows += rows
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-progress":
		if !exists || state.AttemptID != request.fullSync.AttemptID {
			err = errors.New("full sync scan attempt was superseded")
			break
		}
		// Row counts follow committed batches; only the table count comes from the scan.
		if state.Progress.Tables == request.fullSync.Progress.Tables {
			break // Still run the normal command-report schedule below.
		}
		state.Progress.Tables = request.fullSync.Progress.Tables
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-drained":
		if !exists || state.AttemptID != request.fullSync.AttemptID || request.fullSync.Position.GetGtid() == "" || pc.Pipeline.Parameters.FullsyncMode != "consistent_snapshot" {
			err = errors.New("invalid full sync cutover")
			break
		}
		state.Position = request.fullSync.Position.DeepCopy()
		n.state.FullSync[id] = state
		err = n.save()
	case "full-sync-finish":
		if !exists || state.Progress.Stage != "STREAMING" || state.Progress.CompletedBatches != state.Progress.TotalBatches || state.Progress.LoadedRows != state.Progress.ScannedRows || !n.state.Positions[cmd.PipelineId].Equal(state.Position) {
			err = errors.New("full sync is not fully committed")
			break
		}
		if request.fullSync.High != "" {
			state.High = request.fullSync.High
		}
		state.Progress.Stage = "COMPLETED"
		cmd.Status = "completed"
		cmd.Position = iproto.CloneMessage(state.Position)
		cmd.Message = "full sync completed; start channel to continue from snapshot binlog position"
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		delete(n.state.FullSync, id)
		if state.High != "" {
			n.state.ReplayWindows[cmd.PipelineId] = state.High
		} else {
			delete(n.state.ReplayWindows, cmd.PipelineId)
		}
		cmd.FullSync = state.Progress
		n.state.Commands[id] = iproto.CloneMessage(cmd)
		err = n.save()
	case "full-sync-failed":
		n.discardFullSyncBatch(cmd.PipelineId, id)
		if state.Progress == nil {
			state.Progress = &runtimev1alpha1.FullSyncProgress{}
		}
		state.Progress.Stage = "FAILED"
		state.Progress.Attempt = max(1, state.Progress.Attempt)
		cmd.Status = "failed"
		cmd.Message = request.command.Message
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		cmd.FullSync = state.Progress
		n.state.Commands[id] = iproto.CloneMessage(cmd)
		delete(n.state.FullSync, id)
		err = n.save()
	case "full-sync-retry":
		if cmd.Message != request.command.Message {
			slog.Warn("full sync retry scheduled", slog.String("command_id", id), slog.String("pipeline_id", cmd.PipelineId), slog.String("reason", request.command.Message))
		}
		cmd.Message = request.command.Message
		n.state.Commands[id] = iproto.CloneMessage(cmd)
		err = n.save()
	default:
		err = errors.New("unknown full sync owner request")
	}
	if err == nil {
		if cmd.Status == "running" {
			progress := iproto.CloneMessage(state.Progress)
			cmd.FullSync = progress
			n.state.Commands[id] = iproto.CloneMessage(cmd)
		}
		if cmd.Status != "running" || request.kind == "full-sync-begin" || request.kind == "full-sync-started" || time.Since(state.ReportedAt) >= time.Second {
			state.ReportedAt = time.Now().UTC()
			if _, active := n.state.FullSync[id]; active {
				n.state.FullSync[id] = state
			}
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		}
	}
	request.respond(responseMessage{fullSync: state, err: err})
	return true
}

// resumable reports whether the manifest of a failed attempt can be
// continued rather than replaced: it must belong to this command, pipeline,
// configuration revision and position epoch, and must hold a baseline with the
// table fingerprint a segmented scan wrote.
func (state FullSyncManifest) resumable(exists bool, commandID, pipelineID string, revision, epoch uint64) bool {
	return exists && state.Progress.Stage == "STREAMING" && state.CommandID == commandID && state.PipelineID == pipelineID &&
		state.Revision == revision && state.Epoch == epoch && state.Fingerprint != "" &&
		(state.Position.GetFile() != "" || state.Position.GetGtid() != "")
}

func (n *runtimeOwner) resumeFullSync(ctx context.Context) {
	for _, cmd := range n.state.Commands {
		if cmd.Status == "running" && isFullSync(cmd.Action) {
			n.startFullSync(ctx, cmd)
		}
	}
}

func (n *runtimeOwner) startFullSync(ctx context.Context, cmd *runtimev1alpha1.Command) {
	cmd = iproto.CloneMessage(cmd)
	key := "command/" + cmd.Id
	if _, exists := n.workers[key]; exists {
		return
	}
	pc, found := n.pipeline(cmd.PipelineId, 0)
	if !found || strings.EqualFold(pc.Channel.Status, "START") || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) || !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "BINLOG") {
		cmd.Status = "failed"
		cmd.Message = "full sync requires an assigned paused or stopped BINLOG pipeline"
		cmd.CompletedAt = metav1.Timestamp(time.Now().UTC())
		cmd.FullSync = &runtimev1alpha1.FullSyncProgress{Stage: "FAILED", Attempt: 1}
		n.state.Commands[cmd.Id] = iproto.CloneMessage(cmd)
		if n.save() == nil {
			n.report(ctx, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		}
		return
	}
	owned := pc.DeepCopy()
	pc = iproto.CloneMessage(owned)
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	n.workers[key] = worker{cancel: cancel, done: done}
	revision := n.state.Config.Revision
	n.wg.Go(func() {
		defer close(done)
		defer cancel()
		// Failures are counted per worker run: a node restart is not a failed
		// attempt and starts the budget over. An attempt that committed batches
		// made progress, so only consecutive attempts without any count. Attempts
		// that failed because a peer or the coordinator was unreachable are not
		// counted at all; they are retried with a growing delay.
		failures, waiting := 0, 0
		for workerCtx.Err() == nil {
			var err error
			batchesBefore := n.submit(workerCtx, requestMessage{kind: "full-sync-lookup", command: cmd}).fullSync.Progress.GetTotalBatches()
			if !found {
				err = errors.New("full sync pipeline is unavailable")
			} else if leasing, ok := n.bus.(transport.LeaseBus); ok {
				err = leasing.WithLease(workerCtx, "source."+pc.Pipeline.Id, func(leaseCtx context.Context, publisher transport.Lease) error {
					return n.runFullSync(leaseCtx, cmd, pc, revision, publisher)
				})
			} else {
				err = n.runFullSync(workerCtx, cmd, pc, revision, nil)
			}
			if workerCtx.Err() != nil || err == nil {
				return
			}
			cmd.Message = err.Error()
			state := n.submit(workerCtx, requestMessage{kind: "full-sync-lookup", command: cmd})
			var retry bool
			failures, waiting, retry = nextFullSyncAttempt(failures, waiting, err, state.err == nil && state.fullSync.Progress.GetTotalBatches() > batchesBefore)
			if found && pc.Pipeline.Parameters.FullsyncMode == "consistent_snapshot" && state.fullSync.Position.GetGtid() != "" {
				retry = false
			}
			if state.err == nil {
				if retry {
					slog.Warn("full sync scan attempt failed", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.Int("failures", failures), slog.Int("waiting", waiting), slog.Any("error", err))
				} else {
					if n.submit(workerCtx, requestMessage{kind: "full-sync-failed", command: cmd}).err == nil {
						return
					}
				}
			}
			n.submit(workerCtx, requestMessage{kind: "full-sync-retry", command: cmd})
			timer := time.NewTimer(fullSyncRetryDelay(waiting))
			select {
			case <-workerCtx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	})
}

// discardFullSyncBatch drops the unacknowledged batch a superseded or abandoned
// full sync attempt left in flight (one pending batch or a whole window), so
// the next attempt may publish. Only the node owner calls it, and it never
// touches an incremental batch.
func (n *runtimeOwner) discardFullSyncBatch(pipelineID, commandID string) {
	superseded := func(id string) {
		if waiting := n.waits[id]; waiting != nil {
			delete(n.waits, id)
			select {
			case waiting <- responseMessage{err: errors.New("full sync scan attempt was superseded")}:
			default:
			}
		}
		n.completeBatchPublications(id)
	}
	if entries := n.state.Windows[pipelineID]; len(entries) > 0 && entries[0].Batch.FullSyncId == commandID {
		// A full sync window holds only that command's batches.
		for _, entry := range entries {
			superseded(entry.Batch.Id)
		}
		delete(n.state.Windows, pipelineID)
		delete(n.state.Pending, pipelineID)
		return
	}
	pending, exists := n.state.Pending[pipelineID]
	if !exists || pending.FullSyncId != commandID {
		return
	}
	delete(n.state.Pending, pipelineID)
	superseded(pending.Id)
}

// runFullSync streams a bounded window of batches and saves the cursor after
// each target commit. A resumed pass can replay in-flight rows under new IDs,
// so the target must accept repeated writes via UPSERT.
func (n *runtimeOwner) runFullSync(ctx context.Context, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease) (resultErr error) {
	if !strings.EqualFold(pc.Pipeline.Parameters.ConflictPolicy, "UPSERT") {
		return errFullSyncConflictPolicy
	}
	begun := n.submit(ctx, requestMessage{kind: "full-sync-begin", command: cmd})
	if begun.err != nil {
		return begun.err
	}
	state := begun.fullSync
	control, err := n.claimFullSync(ctx, pc, revision, publisher)
	if err != nil {
		return err
	}
	leaseCtx := ctx
	ctx, stopCheckpoint, _ := source.MaintainCheckpoint(ctx, publisher, pc.Pipeline.Id, func(checkpointCtx context.Context) error {
		return n.compactCheckpoint(checkpointCtx, pc, revision, publisher.(checkpointLease), control)
	})
	defer func() {
		if err := stopCheckpoint(); err != nil {
			resultErr = err
		}
	}()
	processor, err := engine.New(pc)
	if err != nil {
		return err
	}
	defer processor.Close()
	var resume *engine.SegmentResume
	if state.Position.GetFile() != "" || state.Position.GetGtid() != "" {
		resume = &engine.SegmentResume{Base: iproto.CloneMessage(state.Position), Fingerprint: state.Fingerprint}
		if state.Cursor != nil {
			resume.Cursor = *state.Cursor.DeepCopy()
		}
		slog.Info("full sync resumes", slog.String("command_id", cmd.Id), slog.String("pipeline_id", cmd.PipelineId), slog.Uint64("table", resume.Cursor.Table), slog.Uint64("batches", state.Progress.TotalBatches))
	}
	ctx, failScan := context.WithCancelCause(ctx)
	defer failScan(nil)
	var capture *pendingCapture
	defer func() {
		if capture != nil {
			if err := capture.finish(); err != nil {
				resultErr = err
			}
		}
	}()
	var window *source.Window
	if fullSyncWindow(pc, control) > 1 {
		window = source.NewWindow(ctx, failScan, source.Config{Pipeline: pc, Revision: revision, Factory: n.openSource}, n.sourceCallbacks(), control,
			func(ctx context.Context, _ source.Processor, _ *datav1alpha1.DataBatch, metric *telemetryv1alpha1.Metric) error {
				return n.reportFullSyncExtract(ctx, cmd, metric, control)
			})
		defer window.Close()
	}
	// Every scan and catch-up batch keeps the incremental checkpoint fixed.
	// Only the final barrier may advance it, after both windows have drained.
	emit := func(raw *datav1alpha1.DataBatch, committed func(context.Context) error) error {
		raw.FullSyncId, raw.PipelineId, raw.Revision = cmd.Id, cmd.PipelineId, state.Revision
		raw.Position = iproto.CloneMessage(control.Position)
		if window != nil {
			return window.Submit(ctx, raw, 0, committed)
		}
		batch, metric, err := workermodel.Extract(ctx, processor, raw)
		if err != nil {
			return err
		}
		if err := n.reportFullSyncExtract(ctx, cmd, metric, control); err != nil {
			return err
		}
		batch.Stage = "transform"
		if err := n.submit(ctx, requestMessage{kind: "outbound", batch: batch, revision: revision, control: control}).err; err != nil {
			return err
		}
		if committed != nil {
			return committed(ctx)
		}
		return nil
	}
	result, err := processor.SegmentedSnapshot(ctx, state.AttemptID, resume, func(base *corev1alpha1.Position, fingerprint string, estimatedRows uint64) error {
		started := state
		started.Position, started.Fingerprint = base, fingerprint
		started.Progress = &runtimev1alpha1.FullSyncProgress{EstimatedRows: estimatedRows}
		if err := n.submit(ctx, requestMessage{kind: "full-sync-started", command: cmd, fullSync: started}).err; err != nil {
			return err
		}
		if pc.Pipeline.Parameters.FullsyncMode == "consistent_snapshot" {
			var err error
			capture, err = n.capturePending(ctx, failScan, pc, cmd.Id, base)
			return err
		}
		return nil
	}, func(raw *datav1alpha1.DataBatch, next engine.SegmentCursor) error {
		// Count the rows read, even when Lua filters some of them out.
		emitted := state
		emitted.Progress = &runtimev1alpha1.FullSyncProgress{ScannedRows: uint64(len(raw.Events))}
		emitted.Cursor = next.DeepCopy()
		return emit(raw, func(ctx context.Context) error {
			return n.submit(ctx, requestMessage{kind: "full-sync-emitted", command: cmd, fullSync: emitted}).err
		})
	}, func(tables, _ uint64) error {
		progress := state
		progress.Progress = &runtimev1alpha1.FullSyncProgress{Tables: tables}
		return n.submit(ctx, requestMessage{kind: "full-sync-progress", command: cmd, fullSync: progress}).err
	})
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if errors.Is(err, engine.ErrSegmentRestart) {
		// The saved baseline or cursor is unusable: forget the job so the next
		// attempt starts a new one.
		if restart := n.submit(ctx, requestMessage{kind: "full-sync-restart", command: cmd, fullSync: state}).err; restart != nil {
			return errors.Join(err, restart)
		}
	}
	if err != nil {
		return err
	}
	if window != nil {
		if err := window.Drain(ctx); err != nil {
			return err
		}
	}
	if capture != nil {
		if err := capture.finish(); err != nil {
			return err
		}
		last, err := capture.drain(ctx, result.Base, func(raw *datav1alpha1.DataBatch) error {
			return emit(raw, nil)
		})
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if err != nil {
			return err
		}
		if window != nil {
			if err := window.Drain(ctx); err != nil {
				return err
			}
		}
		if err = n.submit(ctx, requestMessage{kind: "full-sync-drained", command: cmd, fullSync: FullSyncManifest{AttemptID: state.AttemptID, Position: last}}).err; err != nil {
			return err
		}
		result.Base = last
	}
	if err := n.publishFullSyncBarrier(ctx, leaseCtx, stopCheckpoint, cmd, pc, revision, publisher, control, state.AttemptID, result.Base); err != nil {
		return err
	}
	if err = n.submit(leaseCtx, requestMessage{kind: "full-sync-finish", command: cmd, fullSync: FullSyncManifest{High: result.High}}).err; err != nil {
		return err
	}
	if capture != nil {
		if err = capture.queue.ClearPending(leaseCtx, capture.job); err != nil {
			slog.Warn("pending cleanup failed", slog.Any("err", err))
		}
	}
	return nil
}

// reportFullSyncExtract reports the extract stage of one full sync batch, as
// the incremental selector does, so the metrics page shows every stage.
func (n *runtimeOwner) reportFullSyncExtract(ctx context.Context, cmd *runtimev1alpha1.Command, metric *telemetryv1alpha1.Metric, control *runtimev1alpha1.PipelineControl) error {
	status := &telemetryv1alpha1.NodeStatus{PipelineId: cmd.PipelineId, Stage: "extract", Status: "running", Position: iproto.CloneMessage(control.Position)}
	return n.submit(ctx, requestMessage{kind: "telemetry", metric: metric, status: status, control: control}).err
}

// publishFullSyncBarrier publishes the barrier batch that advances the incremental
// checkpoint to the snapshot position and compacts it. It runs only after every
// row batch has been acknowledged.
func (n *runtimeOwner) publishFullSyncBarrier(ctx, leaseCtx context.Context, stopCheckpoint func() error, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease, control *runtimev1alpha1.PipelineControl, attemptID string, position *corev1alpha1.Position) error {
	identity := sha256.Sum256([]byte(attemptID + "/complete"))
	barrier := &datav1alpha1.DataBatch{Id: hex.EncodeToString(identity[:]), PipelineId: pc.Pipeline.Id, FullSyncId: cmd.Id, Position: iproto.CloneMessage(position), At: metav1.Timestamp(time.Now().UTC())}
	if err := n.submit(ctx, requestMessage{kind: "outbound", batch: barrier, revision: revision, control: control}).err; err != nil {
		return err
	}
	if err := stopCheckpoint(); err != nil {
		return err
	}
	if checkpoint, ok := publisher.(checkpointLease); ok {
		if err := n.compactCheckpoint(leaseCtx, pc, revision, checkpoint, control); err != nil {
			return err
		}
	}
	return nil
}

func (n *runtimeOwner) claimFullSync(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease) (*runtimev1alpha1.PipelineControl, error) {
	if publisher == nil {
		result := n.submit(ctx, requestMessage{kind: "lookup", pipeline: pc.Pipeline.Id})
		return result.control, result.err
	}
	var floor uint64
	if checkpoint, ok := publisher.(checkpointLease); ok {
		var err error
		floor, err = n.recoverCheckpoint(ctx, pc, revision, checkpoint)
		if err != nil {
			return &runtimev1alpha1.PipelineControl{}, err
		}
	}
	current := n.controlBarrier(ctx, pc, revision, publisher)
	if current.err != nil {
		return &runtimev1alpha1.PipelineControl{}, current.err
	}
	floor = max(floor, current.control.Generation)
	return n.claimSelector(ctx, pc, revision, publisher, current.control.Position, floor)
}

func isFullSync(action string) bool { return action == "full-sync" }

// validSegmentAdvance checks that a committed batch moves the cursor forward in
// scan order: within one table by exactly one batch, otherwise to a later table.
func validSegmentAdvance(current, next *engine.SegmentCursor) bool {
	if next == nil {
		return false
	}
	if current == nil {
		current = &engine.SegmentCursor{}
	}
	switch {
	case next.Table == current.Table:
		return next.BatchIndex == current.BatchIndex+1
	default:
		return next.Table > current.Table
	}
}

// fullSyncInfrastructureError reports whether err says that the coordination or
// transport layer could not be reached, or was too slow, as opposed to the scan
// itself failing. Such a failure ends when the layer is back; it is no sign that
// the scan cannot finish, so it does not use up the attempts.
func fullSyncInfrastructureError(err error) bool {
	return errors.Is(err, transport.ErrLeaseHeld) || errors.Is(err, transport.ErrLeaseLost) || errors.Is(err, transport.ErrUnroutable) ||
		errors.Is(err, transport.ErrNack) || errors.Is(err, transport.ErrClosed) || errors.Is(err, transport.ErrUnavailable) ||
		errors.Is(err, context.DeadlineExceeded)
}

// nextFullSyncAttempt tracks scan errors separately from infrastructure outages. A committed
// batch resets the failure streak. Waiting for an unavailable peer does not consume the scan
// retry budget.
func nextFullSyncAttempt(failures, waiting int, err error, progressed bool) (nextFailures, nextWaiting int, retry bool) {
	if progressed {
		failures, waiting = 0, 0
	}
	if fullSyncInfrastructureError(err) {
		waiting++
	} else {
		failures++
		waiting = 0
	}
	return failures, waiting, fullSyncRetryable(err) && failures < maxFullSyncAttempts
}

// fullSyncRetryDelay starts at one second and doubles during infrastructure outages, up to
// 30 seconds.
func fullSyncRetryDelay(waiting int) time.Duration {
	if waiting <= 0 {
		return time.Second
	}
	return min(time.Second<<min(waiting-1, 5), 30*time.Second)
}

// fullSyncRetryable reports whether a fresh scan attempt can succeed after err.
func fullSyncRetryable(err error) bool {
	return !errors.Is(err, store.ErrPendingFull) && engine.Classify(err) != "BINLOG_PURGED" && !engine.IsPermanentSnapshotError(err) && !errors.Is(err, errFullSyncConflictPolicy) && !errors.Is(err, transport.ErrMessageTooLarge)
}

// fullSyncWindow returns how many batches one scan attempt may keep in flight.
// A pipeline without a leased selector claim publishes one batch at a time.
func fullSyncWindow(pc *runtimev1alpha1.PipelineConfig, control *runtimev1alpha1.PipelineControl) int {
	if !control.GetInitialized() {
		return 1
	}
	return int(max(1, pc.Pipeline.Parameters.Parallelism))
}
