package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/source"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (n *runtimeOwner) fullSyncBlockingBatch(cmd *runtimev1alpha1.Command) string {
	pending := n.state.Pending[cmd.PipelineId]
	if pending.GetFullSyncId() == cmd.Id && pending.GetId() == n.state.LoadFailureBatch {
		return pending.GetId()
	}
	return ""
}

func (n *runtimeOwner) reportFullSyncLoadFailure(ctx context.Context, pipeline string) {
	id := n.state.Pending[pipeline].GetFullSyncId()
	progress := n.state.FullSync[id].Progress
	if progress.GetStage() != "REPLAYING" {
		return
	}
	cmd := n.state.Commands[id].DeepCopy()
	if cmd.GetStatus() != "running" {
		return
	}
	cmd.FullSync = progress.DeepCopy()
	cmd.FullSync.BlockingBatchId = n.fullSyncBlockingBatch(cmd)
	n.state.Commands[id] = cmd
	n.report(ctx, runtimev1alpha1.KindCommandAck, pipeline, cmd)
}

func snapshotFullyLoaded(p *runtimev1alpha1.FullSyncProgress) bool {
	return p.GetCompletedBatches() == p.GetTotalBatches() && p.GetLoadedRows() == p.GetScannedRows()
}

func fullSyncReplayReceipts(pc *runtimev1alpha1.PipelineConfig) bool {
	for _, pair := range pc.GetPairs() {
		if pair.GetTarget().GetProperties()[database.AtomicReceiptSchemaProperty] == "" {
			return false
		}
	}
	return len(pc.GetPairs()) != 0
}

func validFullSyncReplay(state FullSyncManifest) bool {
	p := state.Progress
	return snapshotFullyLoaded(p) && state.Position.GetGtid() != "" && state.High != "" && p.GetReplayGoal() == state.High &&
		positionAtLeast(&corev1alpha1.Position{Gtid: state.High}, state.Position) &&
		positionAtLeast(p.GetReplayApplied(), state.Position) && positionAtLeast(p.GetReplayRead(), p.GetReplayApplied())
}

func updateFullSyncReplay(state *FullSyncManifest, kind string, update FullSyncManifest) error {
	p := state.Progress
	if kind == "full-sync-replay-start" {
		if p.GetStage() != "STREAMING" || !snapshotFullyLoaded(p) || state.Position.GetGtid() == "" || update.High == "" ||
			!positionAtLeast(&corev1alpha1.Position{Gtid: update.High}, state.Position) {
			return errors.New("full sync cannot replay without a committed scan and a valid GTID high water mark")
		}
		state.High, p.ReplayGoal = update.High, update.High
		p.Stage = "REPLAYING"
		p.ReplayRead = state.Position.DeepCopy()
		p.ReplayApplied = state.Position.DeepCopy()
		return nil
	}
	if p.GetStage() != "REPLAYING" || update.Position.GetGtid() == "" {
		return errors.New("full sync replay position without an active replay")
	}
	if kind == "full-sync-replay-read" {
		if !positionAtLeast(update.Position, p.ReplayRead) {
			return errors.New("full sync replay read position would rewind")
		}
		p.ReplayRead = update.Position.DeepCopy()
		return nil
	}
	if !positionAtLeast(update.Position, p.ReplayApplied) || !positionAtLeast(p.ReplayRead, update.Position) {
		return errors.New("full sync replay received an invalid committed position")
	}
	p.ReplayApplied = update.Position.DeepCopy()
	return nil
}

// replayFullSync uses the same window and target acknowledgements as the scan.
// The saved replay cursor advances only once the target commits its batch.
func (n *runtimeOwner) replayFullSync(ctx context.Context, cmd *runtimev1alpha1.Command, pc *runtimev1alpha1.PipelineConfig, control *runtimev1alpha1.PipelineControl, state FullSyncManifest, processor *engine.Engine, window *source.Window, emit func(*datav1alpha1.DataBatch, func(context.Context) error) error) (*corev1alpha1.Position, error) {
	if strings.EqualFold(pc.Pipeline.Parameters.FullsyncMode, "segmented_replay") {
		if err := processor.SetReplayWindow(state.High); err != nil {
			return nil, err
		}
	}
	position := iproto.CloneMessage(state.Progress.ReplayApplied)
	forward := func(batch *datav1alpha1.DataBatch, read *corev1alpha1.Position) error {
		return emit(batch, func(commitCtx context.Context) error {
			if err := n.submit(commitCtx, requestMessage{kind: "full-sync-replay-applied", command: cmd, control: control, fullSyncBatchID: batch.Id,
				fullSync: FullSyncManifest{AttemptID: state.AttemptID, Position: read}}).err; err != nil {
				return err
			}
			position = read
			return nil
		})
	}
	if len(state.Admissions) != 0 {
		for _, admission := range state.Admissions {
			batch, err := n.restoreFullSyncBatch(ctx, state, admission, control, window == nil)
			if err != nil {
				return nil, err
			}
			if err := forward(batch, admission.ReplayPosition); err != nil {
				return nil, err
			}
		}
		if window != nil {
			if err := window.Drain(ctx); err != nil {
				return nil, err
			}
		}
	}
	lastRead := position
	err := processor.ReplayThrough(ctx, position, state.High, func(readCtx context.Context, raw *datav1alpha1.DataBatch) error {
		read := iproto.CloneMessage(raw.Position)
		// Binlog rotations can yield an empty checkpoint at the same GTID set.
		if state.ReplayResume && len(raw.Events) == 0 && positionAtLeast(read, lastRead) && positionAtLeast(lastRead, read) {
			return nil
		}
		// The command gives each captured transaction its own stable identity,
		// including when a new generation replays a lost target acknowledgement.
		id := sha256.Sum256([]byte(cmd.Id + "/replay/" + raw.Id))
		raw.Id = hex.EncodeToString(id[:])
		prepareFullSyncBatch(raw, state, control)
		request := requestMessage{kind: "full-sync-replay-read", command: cmd, fullSync: FullSyncManifest{AttemptID: state.AttemptID, Position: read}}
		if state.ReplayResume {
			if window == nil {
				// Serial Extract can discard rows before their first encoding.
				var err error
				raw, err = n.extractFullSyncBatch(ctx, cmd, processor, control, raw)
				if err != nil {
					return err
				}
			}
			request.kind, request.batch, request.control = "full-sync-admit", raw, control
		}
		if err := n.submit(readCtx, request).err; err != nil {
			return err
		}
		lastRead = read
		return forward(raw, read)
	})
	if err != nil {
		return nil, err
	}
	if window != nil {
		if err := window.Drain(ctx); err != nil {
			return nil, err
		}
	}
	return position, nil
}
