package node

import (
	"context"
	"errors"
	"slices"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/fileinventory"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	claimRetryInterval   = 2 * time.Second
	claimResponseTimeout = 90 * time.Second
)

var (
	errClaimResponseTimeout = errors.New("selector claim response timed out")
	errSnapshotFenceRetired = errors.New("snapshot receipt generation has been retired")
)

// pendingBatch and the outbox are accessed only by the node owner.
func (n *runtimeOwner) pendingBatch(id string) bool {
	for _, batch := range n.state.Pending {
		if batch.Id == id {
			return true
		}
	}
	for _, entries := range n.state.Windows {
		for _, entry := range entries {
			if entry.Batch.Id == id {
				return true
			}
		}
	}
	return false
}

func (n *runtimeOwner) completeBatchPublications(id string) {
	for key, job := range n.state.Outbox {
		if job.BatchID == id {
			delete(n.state.Outbox, key)
			delete(n.publishedAt, key)
		}
	}
}

func (n *runtimeOwner) pruneFencedPublications(control *runtimev1alpha1.PipelineControl) {
	n.sweepPublicationMetadata()
	for key, job := range n.state.Outbox {
		if job.BatchID == "" {
			continue
		}
		metadata, _, err := n.metadataForPublication(job)
		if err != nil || metadata.pipelineID != control.PipelineId || metadata.kind != runtimev1alpha1.KindData {
			continue
		}
		if metadata.epoch != control.Epoch || metadata.generation != control.Generation || metadata.leadership != control.Leadership {
			delete(n.state.Outbox, key)
			delete(n.publishedAt, key)
		}
	}
	n.sweepPublicationMetadata()
}

func (n *runtimeOwner) claimSelector(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease, start *corev1alpha1.Position, floor uint64) (*runtimev1alpha1.PipelineControl, error) {
	return n.claimSelectorSnapshot(ctx, pc, revision, publisher, start, floor, 0, false)
}

func (n *runtimeOwner) claimSelectorSnapshot(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease, start *corev1alpha1.Position, floor, snapshotGeneration uint64, resumeSnapshot bool) (*runtimev1alpha1.PipelineControl, error) {
	for {
		if floor == ^uint64(0) {
			return &runtimev1alpha1.PipelineControl{}, errors.New("selector generation exhausted")
		}
		claim := &runtimev1alpha1.PipelineControl{Id: metav1.NewID(), PipelineId: pc.Pipeline.Id, Kind: "CLAIM", Epoch: pc.Pipeline.Parameters.PositionEpoch, Generation: floor + 1, Leadership: metav1.NewID(), SourceId: workermodel.SourceID(pc), Position: start, Initialized: true}
		if resumeSnapshot {
			claim.SnapshotGeneration = snapshotGeneration
			if claim.SnapshotGeneration == 0 {
				claim.SnapshotGeneration = claim.Generation
			}
		}
		reply := make(chan responseMessage, 1)
		registered := n.submit(ctx, requestMessage{kind: "claim-register", control: claim, controlWait: reply, revision: revision})
		if registered.err != nil {
			return &runtimev1alpha1.PipelineControl{}, registered.err
		}
		response := (<-chan responseMessage)(reply)
		job, err := n.encoder.Build(runtimev1alpha1.KindControl, pc.Pipeline.Id, revision, claim, iproto.ControlRoute(pc.Pipeline.Id), pc.Token, "")
		body := job.Body
		if err == nil {
			bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
			if checkpoint, ok := publisher.(checkpointLease); ok {
				err = checkpoint.Compact(bounded, pc.Pipeline.Id, body)
			}
			if err == nil {
				err = publisher.Publish(bounded, iproto.ControlRoute(pc.Pipeline.Id), body)
			}
			cancel()
		}
		if err != nil {
			n.forgetClaim(claim.Id)
			return &runtimev1alpha1.PipelineControl{}, err
		}
		if response != nil {
			// A peer receipt does not establish that the loader adopted this
			// claim. Its persisted checkpoint may also be ahead of our mirror.
			result, err := awaitClaimResponse(ctx, response, claimRetryInterval, claimResponseTimeout, func(ctx context.Context) error {
				bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				return publisher.Publish(bounded, iproto.ControlRoute(pc.Pipeline.Id), body)
			})
			if err != nil {
				n.forgetClaim(claim.Id)
				return &runtimev1alpha1.PipelineControl{}, err
			}
			n.forgetClaim(claim.Id)
			if result.err != nil {
				return &runtimev1alpha1.PipelineControl{}, result.err
			}
			if !result.control.Accepted {
				if snapshotFenceRetired(result.control.Committed, snapshotGeneration) {
					return &runtimev1alpha1.PipelineControl{}, errSnapshotFenceRetired
				}
				floor = max(claim.Generation, result.control.Committed.Generation)
				start = iproto.CloneMessage(result.control.Committed.Position)
				continue
			}
		}
		current := n.controlBarrier(ctx, pc, revision, publisher)
		if current.err != nil {
			return &runtimev1alpha1.PipelineControl{}, current.err
		}
		if current.control.Generation != claim.Generation || current.control.Leadership != claim.Leadership || current.control.SnapshotGeneration != claim.SnapshotGeneration {
			return &runtimev1alpha1.PipelineControl{}, errors.New("selector claim was superseded")
		}
		return current.control, nil
	}
}

func snapshotFenceRetired(control *runtimev1alpha1.PipelineControl, origin uint64) bool {
	return origin != 0 && control.GetInitialized() && control.GetGeneration() >= origin && control.GetSnapshotGeneration() != origin
}

func (n *runtimeOwner) forgetClaim(id string) {
	cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n.submit(cleanup, requestMessage{kind: "claim-forget", control: &runtimev1alpha1.PipelineControl{Id: id}})
}

func (n *runtimeOwner) sendClaimResult(pc *runtimev1alpha1.PipelineConfig, revision uint64, claim, current *runtimev1alpha1.PipelineControl, accepted bool) error {
	current = iproto.CloneMessage(current)
	if !slices.Contains(pc.Pipeline.LoadNodes, n.config.GetId()) {
		return nil
	}
	current.Committed, current.CorrelationId, current.Accepted = nil, "", false
	kind := "CLAIM_REJECT"
	if accepted {
		kind = "CLAIM_ACK"
	}
	response := &runtimev1alpha1.PipelineControl{Id: metav1.NewID(), Kind: kind, PipelineId: pc.Pipeline.Id, Epoch: claim.Epoch, Generation: claim.Generation, Leadership: claim.Leadership, SourceId: workermodel.SourceID(pc), CorrelationId: claim.Id, Accepted: accepted, Committed: current}
	envelope, err := n.encoder.Envelope(runtimev1alpha1.KindControl, pc.Pipeline.Id, revision, response)
	if err != nil {
		return err
	}
	return n.persistClaimReport(iproto.NodeRoute(pc.Pipeline.SelectNodes[0], "claim-result"), envelope, pc.Token)
}

func (n *runtimeOwner) handleClaimResponse(envelope *runtimev1alpha1.Envelope, response *runtimev1alpha1.PipelineControl, pc *runtimev1alpha1.PipelineConfig) error {
	claim, exists := n.claims[response.CorrelationId]
	if !exists {
		return nil // A late response cannot mutate a subsequent generation.
	}
	if !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) || !slices.Contains(pc.Pipeline.LoadNodes, envelope.NodeId) || !n.acceptsRevision(pc.Pipeline.Id, envelope.Revision) || claim.PipelineId != pc.Pipeline.Id || response.Generation != claim.Generation || response.Leadership != claim.Leadership || response.SourceId != workermodel.SourceID(pc) || response.Accepted != (response.Kind == "CLAIM_ACK") {
		return errors.New("invalid selector claim acknowledgement")
	}
	baseline := response.Committed
	if baseline == nil || baseline.Committed != nil || !baseline.Initialized || baseline.PipelineId != pc.Pipeline.Id || baseline.SourceId != workermodel.SourceID(pc) || baseline.Epoch != claim.Epoch || baseline.Generation == 0 || !metav1.ValidID(baseline.Leadership) || !positionAtLeast(baseline.Position, claim.Position) {
		return errors.New("invalid loader checkpoint acknowledgement")
	}
	if response.Accepted && (baseline.Generation != claim.Generation || baseline.Leadership != claim.Leadership || baseline.SnapshotGeneration != claim.SnapshotGeneration) {
		return errors.New("loader accepted a different selector claim")
	}
	current := iproto.CloneMessage(n.state.Controls[pc.Pipeline.Id])
	if current.Generation != claim.Generation || current.Leadership != claim.Leadership {
		// The local mirror never adopted this claim: it was rejected here too, or
		// another selector has since claimed. Nothing may be persisted from the
		// answer, but the waiting selector must still learn it. Dropping it leaves
		// the claim republished until claimResponseTimeout ends the worker.
		n.deliverClaimResponse(claim, response, baseline)
		return nil
	}
	if !positionAtLeast(baseline.Position, current.Position) {
		return errors.New("loader acknowledgement would rewind checkpoint")
	}
	if baseline.Generation == current.Generation && baseline.Leadership == current.Leadership {
		if baseline.WindowSequence < current.WindowSequence {
			return errors.New("loader acknowledgement would rewind the ordered checkpoint")
		}
		current.WindowSequence = baseline.WindowSequence
	}
	// A loader rejection can reveal a SQL commit whose return message was
	// delayed or lost. Persist that confirmed position before re-claiming.
	current.Position, current.BatchId = iproto.CloneMessage(baseline.Position), baseline.BatchId
	n.state.Controls[pc.Pipeline.Id] = iproto.CloneMessage(current)
	n.state.Positions[pc.Pipeline.Id] = iproto.CloneMessage(current.Position)
	if !response.Accepted {
		entries := n.state.Windows[pc.Pipeline.Id]
		confirmed := slices.IndexFunc(entries, func(entry PendingWindowBatch) bool {
			return entry.Batch.FullSyncId == "" && entry.Batch.Epoch == baseline.Epoch && entry.Batch.Id == baseline.BatchId
		})
		covers := func(batch *datav1alpha1.DataBatch) bool {
			if batch.WindowSequence != 0 {
				return checkpointCoversBatch(baseline, batch)
			}
			return batch.FullSyncId == "" && positionAtLeast(baseline.Position, batch.Position)
		}
		if pending, ok := n.state.Pending[pc.Pipeline.Id]; ok && covers(pending) {
			n.completeBatchPublications(pending.Id)
			delete(n.state.Pending, pc.Pipeline.Id)
		}
		for i := 0; len(entries) != 0 && (i <= confirmed || covers(entries[0].Batch)); i++ {
			n.completeBatchPublications(entries[0].Batch.Id)
			entries = entries[1:]
		}
		if len(entries) == 0 {
			delete(n.state.Windows, pc.Pipeline.Id)
		} else {
			n.state.Windows[pc.Pipeline.Id] = entries
			n.state.Pending[pc.Pipeline.Id] = entries[0].Batch
		}
	}
	n.reconcileOrderedReady(current)
	if err := n.save(); err != nil {
		return err
	}
	n.deliverClaimResponse(claim, response, baseline)
	return nil
}

// deliverClaimResponse hands the loader's answer to the selector waiting on
// claim and retires the registration, so a later duplicate answer is ignored.
func (n *runtimeOwner) deliverClaimResponse(claim, response, baseline *runtimev1alpha1.PipelineControl) {
	waiting := n.waits["claim/"+claim.Id]
	if waiting == nil {
		return
	}
	delete(n.waits, "claim/"+claim.Id)
	delete(n.claims, claim.Id)
	owned := iproto.CloneMessage(response)
	owned.Committed = fileinventory.CopyControl(baseline)
	select {
	case waiting <- responseMessage{control: owned}:
	default:
	}
}

// awaitClaimResponse waits for the loader's answer to a selector claim and
// republishes the claim every retryEvery. It gives up after timeout so a lost
// answer or a failed loader ends the select worker, whose exit lets the owner
// ticker start a fresh one instead of leaving the pipeline idle indefinitely.
func awaitClaimResponse(ctx context.Context, response <-chan responseMessage, retryEvery, timeout time.Duration, republish func(context.Context) error) (responseMessage, error) {
	retry := time.NewTicker(retryEvery)
	defer retry.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case result := <-response:
			return result, nil
		case <-ctx.Done():
			return responseMessage{}, ctx.Err()
		case <-deadline.C:
			return responseMessage{}, errClaimResponseTimeout
		case <-retry.C:
			if err := republish(ctx); err != nil {
				return responseMessage{}, err
			}
		}
	}
}
