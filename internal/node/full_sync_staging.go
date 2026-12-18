package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/node/source"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	fullSyncStagePrefix   = "node/full-sync-stage"
	fullSyncStageGCPrefix = "node/full-sync-stage-gc"
)

var errFullSyncStageLost = errors.New("sealed consistent snapshot staging is incomplete")

type stagedFullSyncBatch struct {
	Admission FullSyncAdmission `json:"admission"`
	Body      snapshotBatch     `json:"body"`
}

func materializedFullSync(cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig) bool {
	return cmd.GetSnapshotResume() && cmd.GetFullSyncCompletion() != "" &&
		pc.GetPipeline().GetParameters().GetFullsyncMode() == "consistent_snapshot"
}

func validStagedFullSync(state FullSyncManifest) bool {
	progress := state.Progress
	if progress.GetCompletedBatches() > progress.GetTotalBatches() ||
		uint64(len(state.Admissions)) > progress.GetTotalBatches()-progress.GetCompletedBatches() && !state.ReplayResume {
		return false
	}
	if state.High == "" {
		return progress.GetStage() == "STREAMING" && progress.GetCompletedBatches() == 0 &&
			progress.GetLoadedRows() == 0 && len(state.Admissions) == 0 &&
			(progress.GetTotalBatches() == 0 || state.SnapshotGeneration != 0 && state.Position.GetGtid() != "" && state.Cursor != nil)
	}
	return state.SnapshotGeneration != 0 && state.Position.GetGtid() != "" &&
		state.Fingerprint != "" && positionAtLeast(&corev1alpha1.Position{Gtid: state.High}, state.Position)
}

func stagedFullSyncKey(attemptID string, sequence uint64) string {
	return fmt.Sprintf("%s/%s/%07d", fullSyncStagePrefix, attemptID, sequence)
}

func (state FullSyncManifest) retireFullSyncStaging() []store.Item {
	if state.Progress.GetCompletedBatches() >= state.Progress.GetTotalBatches() {
		return nil
	}
	return []store.Item{{Key: fullSyncStageGCPrefix + "/" + state.AttemptID, Value: state.AttemptID}}
}

func (n *runtimeOwner) handleFullSyncStaging(request requestMessage, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, state FullSyncManifest) (FullSyncManifest, *datav1alpha1.DataBatch, error) {
	control := n.state.Controls[state.PipelineID]
	progress := state.Progress
	if progress.GetStage() != "STREAMING" || state.AttemptID != request.fullSync.AttemptID ||
		state.SnapshotGeneration == 0 || state.SnapshotGeneration != control.GetSnapshotGeneration() ||
		!control.GetInitialized() || control.GetGeneration() != request.control.GetGeneration() ||
		control.GetLeadership() != request.control.GetLeadership() || control.GetEpoch() != state.Epoch {
		return state, nil, errors.New("consistent snapshot staging claim was superseded")
	}
	var item []store.Item
	var output *datav1alpha1.DataBatch
	switch request.kind {
	case "full-sync-stage":
		if state.High != "" || state.Position.GetGtid() == "" || state.Fingerprint == "" {
			return state, nil, errors.New("consistent snapshot staging has no active source view")
		}
		batch := request.batch
		rows, cursor := request.fullSync.Progress.GetScannedRows(), request.fullSync.Cursor
		admission := FullSyncAdmission{BatchID: batch.GetId(), Rows: rows, Cursor: cursor, Extracted: batch.GetStage() == "transform"}
		if !metav1.ValidID(admission.BatchID) || rows == 0 || !validSegmentAdvance(state.Cursor, cursor) ||
			!batch.GetPosition().Equal(control.GetPosition()) || admission.Extracted && fullSyncWindow(pc, control) != 1 {
			return state, nil, errors.New("invalid consistent snapshot stage batch")
		}
		if err := validateFullSyncAdmissionBody(state, admission, batch); err != nil {
			return state, nil, err
		}
		if progress.TotalBatches >= maxFullSyncBatches || rows > ^uint64(0)-progress.ScannedRows {
			return state, nil, errors.New("full sync exceeds one million batch limit")
		}
		body, err := encodeSnapshotBatch(batch)
		if err != nil {
			return state, nil, err
		}
		progress.TotalBatches++
		progress.ScannedRows += rows
		state.Cursor = cursor.DeepCopy()
		item = []store.Item{{Key: stagedFullSyncKey(state.AttemptID, progress.TotalBatches), Value: stagedFullSyncBatch{Admission: admission, Body: body}}}
	case "full-sync-seal":
		high := request.fullSync.High
		if state.High != "" || state.Position.GetGtid() == "" || high == "" || !positionAtLeast(&corev1alpha1.Position{Gtid: high}, state.Position) {
			return state, nil, errors.New("consistent snapshot staging lacks a valid GTID high water mark")
		}
		state.High, state.Cursor = high, nil
	case "full-sync-promote":
		sequence := progress.CompletedBatches + uint64(len(state.Admissions)) + 1
		if state.High == "" || sequence != request.fullSyncSequence || sequence > progress.TotalBatches ||
			len(state.Admissions) >= fullSyncWindow(pc, control)+1 {
			return state, nil, errors.New("consistent snapshot batch is outside the sealed window")
		}
		var staged stagedFullSyncBatch
		key := stagedFullSyncKey(state.AttemptID, sequence)
		found, err := n.store.Load(key, &staged)
		if err != nil {
			return state, nil, err
		}
		if !found || len(staged.Body) == 0 {
			return state, nil, errFullSyncStageLost
		}
		output, err = staged.Body.restore()
		if err != nil || validateFullSyncAdmissionBody(state, staged.Admission, output) != nil {
			return state, nil, errFullSyncStageLost
		}
		state.Admissions = append(slices.Clone(state.Admissions), staged.Admission)
		if err := state.validateAdmissions(cmd, pc); err != nil {
			return state, nil, err
		}
		item = []store.Item{
			{Key: fullSyncAdmissionKey(state.CommandID, staged.Admission.BatchID), Value: staged.Body},
			{Key: key, Delete: true},
		}
	}
	n.state.FullSync[cmd.Id] = state
	if err := n.saveWith(item...); err != nil {
		return n.state.FullSync[cmd.Id], nil, err
	}
	return state, output, nil
}

func (n *runtimeOwner) materializeFullSync(ctx context.Context, cmd *runtimev1alpha1.Command, state FullSyncManifest, processor *engine.Engine, control *runtimev1alpha1.PipelineControl, serial bool) (FullSyncManifest, error) {
	if state.High != "" {
		return state, nil
	}
	generation := control.GetSnapshotGeneration()
	_, err := processor.SegmentedSnapshot(ctx, state.AttemptID, nil, func(base *corev1alpha1.Position, fingerprint string, estimatedRows uint64) error {
		return n.submit(ctx, requestMessage{kind: "full-sync-started", command: cmd, fullSync: FullSyncManifest{
			AttemptID: state.AttemptID, Position: base, Fingerprint: fingerprint, SnapshotGeneration: generation,
			Progress: &runtimev1alpha1.FullSyncProgress{EstimatedRows: estimatedRows},
		}}).err
	}, func(raw *datav1alpha1.DataBatch, next engine.SegmentCursor) error {
		prepareFullSyncBatch(raw, state, control)
		raw.SnapshotGeneration = generation
		rows := uint64(len(raw.Events))
		if serial {
			// Serial Extract has always been able to filter a row before its first
			// encoding. Save its output here while keeping it off the data path.
			var err error
			raw, err = n.extractFullSyncBatch(ctx, cmd, processor, control, raw)
			if err != nil {
				return err
			}
		}
		return n.submit(ctx, requestMessage{kind: "full-sync-stage", command: cmd, control: control, batch: raw,
			fullSync: FullSyncManifest{AttemptID: state.AttemptID, Cursor: &next, Progress: &runtimev1alpha1.FullSyncProgress{ScannedRows: rows}},
		}).err
	}, func(tables, _ uint64) error {
		return n.submit(ctx, requestMessage{kind: "full-sync-progress", command: cmd,
			fullSync: FullSyncManifest{AttemptID: state.AttemptID, Progress: &runtimev1alpha1.FullSyncProgress{Tables: tables}},
		}).err
	})
	if err != nil {
		return state, err
	}
	high, err := processor.CurrentPosition(ctx)
	if err != nil {
		return state, err
	}
	sealed := n.submit(ctx, requestMessage{kind: "full-sync-seal", command: cmd, control: control,
		fullSync: FullSyncManifest{AttemptID: state.AttemptID, High: high.GetGtid()},
	})
	return sealed.fullSync, sealed.err
}

func (n *runtimeOwner) publishMaterializedFullSync(ctx context.Context, cmd *runtimev1alpha1.Command, state FullSyncManifest, control *runtimev1alpha1.PipelineControl, window *source.Window, emit func(*datav1alpha1.DataBatch, func(context.Context) error) error, checkpoint func(string) func(context.Context) error) error {
	if !validStagedFullSync(state) || state.High == "" {
		return errors.New("cannot publish an unsealed consistent snapshot")
	}
	if err := acceptedDurably(ctx, n.store, nil); err != nil {
		return err
	}
	fresh := state.Progress.CompletedBatches == 0 && len(state.Admissions) == 0
	if fresh {
		// Detect a missing staged document before exposing any rows. An admission
		// means the previous owner could already have reached the target.
		if err := n.verifyStagedFullSync(ctx, state); err != nil {
			return n.restartLostFullSyncStage(ctx, cmd, state, err)
		}
	}
	for _, admission := range state.Admissions {
		batch, err := n.restoreFullSyncBatch(ctx, state, admission, control, window == nil)
		if err != nil {
			return err
		}
		if err := emit(batch, checkpoint(batch.Id)); err != nil {
			return err
		}
	}
	first := state.Progress.CompletedBatches + uint64(len(state.Admissions)) + 1
	for sequence := first; sequence <= state.Progress.TotalBatches; sequence++ {
		promoted := n.submit(ctx, requestMessage{kind: "full-sync-promote", command: cmd, control: control,
			fullSync: FullSyncManifest{AttemptID: state.AttemptID}, fullSyncSequence: sequence,
		})
		if promoted.err != nil {
			if fresh && sequence == 1 {
				return n.restartLostFullSyncStage(ctx, cmd, state, promoted.err)
			}
			return promoted.err
		}
		batch := promoted.batch
		prepareFullSyncBatch(batch, state, control)
		if err := emit(batch, checkpoint(batch.Id)); err != nil {
			return err
		}
	}
	if window != nil {
		return window.Drain(ctx)
	}
	return nil
}

func (n *runtimeOwner) verifyStagedFullSync(ctx context.Context, state FullSyncManifest) error {
	lister, ok := n.store.(store.KeyRangeLister)
	if !ok {
		return errors.New("runtime store cannot list consistent snapshot staging")
	}
	end := state.Progress.TotalBatches + 1
	last := stagedFullSyncKey(state.AttemptID, end)
	for sequence := uint64(1); sequence < end; {
		keys, err := lister.KeysInRange(ctx, stagedFullSyncKey(state.AttemptID, sequence), last, 4096)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return errFullSyncStageLost
		}
		for _, key := range keys {
			if key != stagedFullSyncKey(state.AttemptID, sequence) {
				return errFullSyncStageLost
			}
			sequence++
		}
	}
	return nil
}

func (n *runtimeOwner) restartLostFullSyncStage(ctx context.Context, cmd *runtimev1alpha1.Command, state FullSyncManifest, err error) error {
	if !errors.Is(err, errFullSyncStageLost) {
		return err
	}
	if restart := n.submit(ctx, requestMessage{kind: "full-sync-restart", command: cmd, fullSync: state}).err; restart != nil {
		return fmt.Errorf("reset lost consistent snapshot staging: %w", restart)
	}
	return errors.New("consistent snapshot staging was lost before publication, retrying from a fresh source view")
}

func (n *runtimeOwner) collectFullSyncStages(ctx context.Context) {
	now := time.Now()
	if now.Before(n.fullSyncCleanupAfter) {
		return
	}
	n.fullSyncCleanupAfter = now.Add(time.Minute)
	lister, canList := n.store.(store.KeyRangeLister)
	tx, canWrite := n.store.(store.Transactor)
	if !canList || !canWrite || !n.cleaningFullSync.CompareAndSwap(false, true) {
		return
	}
	n.wg.Go(func() {
		defer n.cleaningFullSync.Store(false)
		if err := collectFullSyncStages(ctx, lister, tx); err != nil && ctx.Err() == nil {
			slog.Warn("consistent snapshot staging cleanup failed", slog.String("pipeline_id", n.pipelineID), slog.Any("error", err))
		}
	})
}

func collectFullSyncStages(ctx context.Context, lister store.KeyRangeLister, tx store.Transactor) error {
	for ctx.Err() == nil {
		markers, err := lister.KeysInRange(ctx, fullSyncStageGCPrefix+"/0", fullSyncStageGCPrefix+"/g", 1)
		if err != nil || len(markers) == 0 {
			return err
		}
		marker := markers[0]
		attemptID := marker[len(fullSyncStageGCPrefix)+1:]
		keys, err := lister.KeysInRange(ctx, stagedFullSyncKey(attemptID, 1), stagedFullSyncKey(attemptID, maxFullSyncBatches+1), 128)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			keys = append(keys, marker)
		}
		deleted := make([]store.Item, 0, len(keys))
		for _, key := range keys {
			deleted = append(deleted, store.Item{Key: key, Delete: true})
		}
		if err := tx.Apply(deleted); err != nil {
			return err
		}
	}
	return ctx.Err()
}
