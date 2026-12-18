package node

import (
	"errors"
	"slices"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/node/stage"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// checkReceiptLoad fences a replay whose receipt may already have been collected.
// Equal positions can still identify different work, so require the committed batch
// identity or a position strictly behind the durable checkpoint.
func (n *runtimeOwner) checkReceiptLoad(batch *datav1alpha1.DataBatch) bool {
	control := n.persisted.Controls[batch.PipelineId]
	if !control.GetInitialized() || control.Epoch != batch.Epoch || control.Generation != batch.Generation || control.Leadership != batch.Leadership {
		return false
	}
	return !engine.AtomicReceiptPassed(control, batch.Id, batch.Position, positionAtLeast)
}

func (n *runtimeOwner) receiptJobDone(pipelineID string) (*runtimev1alpha1.PipelineControl, error) {
	if proof, cached := n.receiptCompletions[pipelineID]; cached {
		return proof, nil
	}
	proof := &runtimev1alpha1.PipelineControl{}
	found, err := n.store.Load("node/receipt-job-done/"+pipelineID, proof)
	if err != nil {
		return nil, err
	}
	if !found {
		proof = nil
	}
	n.cacheReceiptJobDone(pipelineID, proof)
	return proof, nil
}

func (n *runtimeOwner) cacheReceiptJobDone(pipelineID string, proof *runtimev1alpha1.PipelineControl) {
	if n.receiptCompletions == nil {
		n.receiptCompletions = make(map[string]*runtimev1alpha1.PipelineControl)
	}
	n.receiptCompletions[pipelineID] = proof
}

func (n *runtimeOwner) keepReceiptJobDone(current, authority *runtimev1alpha1.PipelineConfig, proof *runtimev1alpha1.PipelineControl) error {
	if !stage.CommandReceiptGCEnabled(authority) || !proof.Initialized || proof.Generation == 0 || !metav1.ValidID(proof.Leadership) ||
		!metav1.ValidID(proof.CorrelationId) || proof.SourceId != workermodel.SourceID(authority) || proof.WindowSequence != 0 ||
		proof.SnapshotGeneration > proof.Generation {
		return transport.Permanent(errors.New("invalid receipt command completion"))
	}
	if !slices.Contains(current.Pipeline.LoadNodes, n.config.GetId()) {
		return nil
	}
	checkpoint := n.persisted.Controls[proof.PipelineId]
	if !checkpoint.GetInitialized() || checkpoint.Epoch != proof.Epoch || checkpoint.Generation < proof.Generation {
		return errors.New("receipt command completion awaits its checkpoint")
	}
	if checkpoint.Generation > proof.Generation {
		return nil // The newer checkpoint already fences the entire earlier run.
	}
	if checkpoint.Leadership != proof.Leadership {
		return transport.Permanent(errors.New("receipt command completion has different leadership"))
	}
	if checkpoint.SnapshotGeneration != proof.SnapshotGeneration {
		return transport.Permanent(errors.New("receipt command completion has different snapshot generation"))
	}
	prior, err := n.receiptJobDone(proof.PipelineId)
	if err != nil {
		return err
	}
	if prior.GetEpoch() == proof.Epoch && prior.GetGeneration() == proof.Generation {
		if prior.GetCorrelationId() != proof.CorrelationId || prior.GetLeadership() != proof.Leadership || prior.GetSnapshotGeneration() != proof.SnapshotGeneration {
			return transport.Permanent(errors.New("conflicting receipt command completion"))
		}
		return nil
	}
	if err := n.store.Save("node/receipt-job-done/"+proof.PipelineId, proof); err != nil {
		return err
	}
	n.cacheReceiptJobDone(proof.PipelineId, proof.DeepCopy())
	return nil
}

func (n *runtimeOwner) checkCommandReceiptLoad(batch *datav1alpha1.DataBatch) (bool, error) {
	checkpoint := n.persisted.Controls[batch.PipelineId]
	if !checkpoint.GetInitialized() || checkpoint.Epoch != batch.Epoch || checkpoint.Generation != batch.Generation || checkpoint.Leadership != batch.Leadership {
		return false, nil
	}
	if batch.SnapshotGeneration != 0 && batch.SnapshotGeneration != checkpoint.SnapshotGeneration {
		return false, transport.Permanent(errors.New("command batch has different snapshot generation"))
	}
	if engine.CatchupReceiptPassed(checkpoint, batch, positionAtLeast) {
		return false, nil
	}
	proof, err := n.receiptJobDone(batch.PipelineId)
	if err != nil {
		return false, err
	}
	closed := proof.GetEpoch() == batch.Epoch && proof.GetGeneration() == batch.Generation && proof.GetLeadership() == batch.Leadership && proof.GetCorrelationId() == batch.FullSyncId
	return !closed, nil
}
