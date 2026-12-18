package node

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// FullSyncAdmission binds a batch to its snapshot cursor or binlog position.
// The first published Extract output replaces the raw batch in the document.
// +k8s:deepcopy-gen=true
type FullSyncAdmission struct {
	BatchID        string                 `json:"batch_id"`
	Cursor         *engine.SegmentCursor  `json:"cursor"`
	Rows           uint64                 `json:"rows"`
	Extracted      bool                   `json:"extracted,omitempty"`
	ReplayPosition *corev1alpha1.Position `json:"replay_position,omitempty"`
}

func fullSyncBarrierID(attemptID string) string {
	identity := sha256.Sum256([]byte(attemptID + "/complete"))
	return hex.EncodeToString(identity[:])
}

func fullSyncAdmissionKey(commandID, batchID string) string {
	return "node/full-sync-admission/" + commandID + "/" + batchID
}

func discardFullSyncAdmission(commandID, batchID string) store.Item {
	return store.Item{Key: fullSyncAdmissionKey(commandID, batchID), Delete: true}
}

func (state FullSyncManifest) releaseAdmissions() []store.Item {
	items := make([]store.Item, 0, len(state.Admissions))
	for _, admission := range state.Admissions {
		items = append(items, discardFullSyncAdmission(state.CommandID, admission.BatchID))
	}
	return items
}

func (state FullSyncManifest) validateAdmissions(cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig) error {
	if state.ReplayResume {
		return state.validateReplayAdmissions(cmd, pc)
	}
	if len(state.Admissions) == 0 {
		return nil
	}
	if !cmd.GetSnapshotResume() || state.SnapshotGeneration == 0 || !state.resumable(true, cmd.Id, pc.Pipeline.Id, state.Revision, pc.Pipeline.Parameters.PositionEpoch) ||
		pc.Pipeline.Parameters.FullsyncMode == "consistent_snapshot" && (!materializedFullSync(cmd, pc) || state.High == "") ||
		len(state.Admissions) > int(max(1, pc.Pipeline.Parameters.Parallelism))+1 {
		return errors.New("invalid persisted full sync admissions")
	}
	seen := make(map[string]bool, len(state.Admissions))
	cursor := state.Cursor
	for _, admission := range state.Admissions {
		if seen[admission.BatchID] || !metav1.ValidID(admission.BatchID) || admission.Rows == 0 || admission.ReplayPosition != nil || !validSegmentAdvance(cursor, admission.Cursor) {
			return errors.New("invalid persisted full sync admission order")
		}
		seen[admission.BatchID], cursor = true, admission.Cursor
	}
	return nil
}

func (state FullSyncManifest) validateReplayAdmissions(cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig) error {
	if cmd.GetFullSyncCompletion() == "" || state.Progress.GetStage() != "REPLAYING" || !fullSyncReplayReceipts(pc) ||
		len(state.Admissions) > int(max(1, pc.Pipeline.Parameters.Parallelism))+1 {
		return errors.New("invalid persisted full sync replay admissions")
	}
	seen := make(map[string]bool, len(state.Admissions))
	position := state.Progress.GetReplayApplied()
	for _, admission := range state.Admissions {
		next := admission.ReplayPosition
		if seen[admission.BatchID] || !metav1.ValidID(admission.BatchID) || admission.Cursor != nil ||
			next.GetGtid() == "" || !positionAtLeast(next, position) || positionAtLeast(position, next) {
			return errors.New("invalid persisted full sync replay admission order")
		}
		seen[admission.BatchID], position = true, next
	}
	if !position.Equal(state.Progress.GetReplayRead()) {
		return errors.New("full sync replay read position does not match its admissions")
	}
	return nil
}

func (n *runtimeOwner) admitFullSyncBatch(request requestMessage, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, state FullSyncManifest) error {
	replay := state.ReplayResume && state.Progress.GetStage() == "REPLAYING"
	if state.AttemptID != request.fullSync.AttemptID || (!replay && state.Progress.GetStage() != "STREAMING") {
		return errors.New("full sync admission attempt was superseded")
	}
	control := n.state.Controls[state.PipelineID]
	if !control.GetInitialized() || control.GetGeneration() != request.control.GetGeneration() || control.GetLeadership() != request.control.GetLeadership() || control.GetEpoch() != state.Epoch {
		return errors.New("full sync admission leadership was superseded")
	}
	batch := request.batch
	width := fullSyncWindow(pc, control)
	extracted := batch.GetStage() == "transform" && replay && width == 1
	if !metav1.ValidID(batch.GetId()) || batch.GetFullSyncId() != cmd.Id || batch.GetPipelineId() != state.PipelineID || batch.GetRevision() != state.Revision ||
		!batch.GetPosition().Equal(control.GetPosition()) || (batch.GetStage() != "" && !extracted) {
		return errors.New("invalid full sync admission")
	}
	// The selector can prepare one batch while Window.Submit waits for space.
	if len(state.Admissions) >= width+1 {
		return errors.New("full sync admission limit exceeded")
	}
	admission := FullSyncAdmission{BatchID: batch.Id, Rows: uint64(len(batch.Events)), Extracted: extracted}
	if replay {
		if batch.GetSnapshotGeneration() != 0 || request.fullSync.Cursor != nil {
			return errors.New("invalid full sync replay admission")
		}
		admission.ReplayPosition = request.fullSync.Position.DeepCopy()
		state.Progress = state.Progress.DeepCopy()
		if err := updateFullSyncReplay(&state, "full-sync-replay-read", request.fullSync); err != nil {
			return err
		}
	} else {
		if state.SnapshotGeneration == 0 || control.GetSnapshotGeneration() != state.SnapshotGeneration || batch.GetSnapshotGeneration() != state.SnapshotGeneration ||
			admission.Rows == 0 || request.fullSync.Cursor == nil {
			return errors.New("invalid full sync snapshot admission")
		}
		if state.Progress.TotalBatches+uint64(len(state.Admissions)) >= maxFullSyncBatches {
			return errors.New("full sync admission limit exceeded")
		}
		admission.Cursor = request.fullSync.Cursor.DeepCopy()
	}
	state.Admissions = append(slices.Clone(state.Admissions), admission)
	if err := state.validateAdmissions(cmd, pc); err != nil {
		return err
	}
	body, err := encodeSnapshotBatch(batch)
	if err != nil {
		return err
	}
	n.state.FullSync[cmd.Id] = state
	return n.saveWith(store.Item{Key: fullSyncAdmissionKey(cmd.Id, batch.Id), Value: body})
}

// prepareFullSyncExtract returns the archive update to commit with publication.
// A lease retry may change the fence and routing, while the Lua output stays fixed.
func (n *runtimeOwner) prepareFullSyncExtract(pc *runtimev1alpha1.PipelineConfig, batch *datav1alpha1.DataBatch) (FullSyncManifest, []store.Item, error) {
	state, exists := n.state.FullSync[batch.FullSyncId]
	replay := state.ReplayResume && state.Progress.GetStage() == "REPLAYING"
	staged := materializedFullSync(n.state.Commands[batch.FullSyncId], pc) && !replay
	if !replay && !staged && (batch.GetSnapshotGeneration() == 0 || !pc.HasLuaMappings()) {
		return FullSyncManifest{}, nil, nil
	}
	if staged && (state.Progress.GetStage() != "STREAMING" || state.High == "" || batch.GetSnapshotGeneration() == 0) {
		return FullSyncManifest{}, nil, errors.New("consistent snapshot is not sealed")
	}
	control := n.state.Controls[batch.PipelineId]
	if !exists || state.CommandID != batch.FullSyncId || state.PipelineID != batch.PipelineId || state.Epoch != batch.Epoch ||
		!control.GetInitialized() || control.GetGeneration() != batch.Generation || control.GetLeadership() != batch.Leadership {
		return FullSyncManifest{}, nil, errors.New("full sync Extract has no active claim")
	}
	if replay {
		if batch.SnapshotGeneration != 0 {
			return FullSyncManifest{}, nil, errors.New("invalid full sync replay generation")
		}
		if batch.Id == fullSyncBarrierID(state.AttemptID) {
			applied := state.Progress.GetReplayApplied()
			if len(state.Admissions) != 0 || len(batch.Events) != 0 || !batch.GetPosition().Equal(applied) || !positionAtLeast(applied, &corev1alpha1.Position{Gtid: state.High}) {
				return FullSyncManifest{}, nil, errors.New("invalid full sync replay barrier")
			}
			return FullSyncManifest{}, nil, nil
		}
	} else if state.Progress.GetStage() != "STREAMING" || state.SnapshotGeneration != batch.SnapshotGeneration || control.GetSnapshotGeneration() != batch.SnapshotGeneration {
		return FullSyncManifest{}, nil, errors.New("full sync Extract has no active snapshot")
	}
	if !batch.GetPosition().Equal(control.GetPosition()) {
		return FullSyncManifest{}, nil, errors.New("full sync Extract position differs from the active checkpoint")
	}
	index := slices.IndexFunc(state.Admissions, func(admission FullSyncAdmission) bool { return admission.BatchID == batch.Id })
	if index < 0 || batch.Stage != "transform" || uint64(len(batch.Events)) > state.Admissions[index].Rows {
		return FullSyncManifest{}, nil, errors.New("invalid full sync Extract output")
	}
	archive := batch.DeepCopy()
	archive.Revision = state.Revision
	archive.Epoch, archive.Generation, archive.WindowSequence = 0, 0, 0
	archive.Origin, archive.Leadership, archive.Windowed = "", "", false
	if state.Admissions[index].Extracted {
		stored, err := n.loadFullSyncAdmission(state, state.Admissions[index])
		if err != nil {
			return FullSyncManifest{}, nil, err
		}
		if staged {
			stored.Position = archive.Position.DeepCopy()
		}
		if !proto.Equal(stored, archive) {
			return FullSyncManifest{}, nil, errors.New("full sync Extract output differs from the published batch")
		}
		return FullSyncManifest{}, nil, nil
	}
	body, err := encodeSnapshotBatch(archive)
	if err != nil {
		return FullSyncManifest{}, nil, err
	}
	state.Admissions = slices.Clone(state.Admissions)
	state.Admissions[index].Extracted = true
	return state, []store.Item{{Key: fullSyncAdmissionKey(state.CommandID, batch.Id), Value: body}}, nil
}

func (n *runtimeOwner) loadFullSyncAdmission(state FullSyncManifest, admission FullSyncAdmission) (*datav1alpha1.DataBatch, error) {
	var body snapshotBatch
	found, err := n.store.Load(fullSyncAdmissionKey(state.CommandID, admission.BatchID), &body)
	if err != nil {
		return nil, err
	}
	if !found || len(body) == 0 {
		return nil, errors.New("missing full sync admission body")
	}
	batch, err := body.restore()
	if err != nil {
		return nil, err
	}
	if err := validateFullSyncAdmissionBody(state, admission, batch); err != nil {
		return nil, err
	}
	return batch, nil
}

func validateFullSyncAdmissionBody(state FullSyncManifest, admission FullSyncAdmission, batch *datav1alpha1.DataBatch) error {
	generation := state.SnapshotGeneration
	if admission.ReplayPosition != nil {
		generation = 0
	}
	if batch.GetId() != admission.BatchID || batch.GetFullSyncId() != state.CommandID || batch.GetPipelineId() != state.PipelineID ||
		batch.GetSnapshotGeneration() != generation || batch.GetRevision() != state.Revision {
		return errors.New("full sync admission body does not match its manifest")
	}
	rows := uint64(len(batch.Events))
	if admission.Extracted {
		if batch.Stage != "transform" || rows > admission.Rows {
			return errors.New("invalid persisted full sync Extract output")
		}
	} else if batch.Stage != "" || rows != admission.Rows {
		return errors.New("invalid persisted full sync raw batch")
	}
	return nil
}
