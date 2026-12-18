package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/fileinventory"
	"xdts.io/mysql/internal/node/publication"
	stagetask "xdts.io/mysql/internal/node/stage"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// controlBarrier drains this node's durable control queue before a worker uses
// its mirror. Only the owner accesses waits and authoritative runtime state.
func (n *runtimeOwner) controlBarrier(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease) responseMessage {
	return n.awaitControlBarrier(ctx, pc, revision, publisher, false)
}

func (n *runtimeOwner) awaitControlBarrier(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher transport.Lease, checkpointOnly bool) responseMessage {
	bounded, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	id := metav1.NewID()
	reply := make(chan responseMessage, 1)
	defer func() {
		cleanup, cancelCleanup := context.WithTimeout(context.Background(), time.Second)
		defer cancelCleanup()
		n.submit(cleanup, requestMessage{kind: "control-forget", control: &runtimev1alpha1.PipelineControl{Id: id}})
	}()
	expires, _ := bounded.Deadline()
	kind := "control-register"
	if checkpointOnly {
		kind = "checkpoint-register"
	}
	registration := n.submit(bounded, requestMessage{kind: kind, control: &runtimev1alpha1.PipelineControl{Id: id}, controlWait: reply, controlExpiresAt: expires})
	if registration.err != nil {
		return registration
	}
	control := &runtimev1alpha1.PipelineControl{Id: id, PipelineId: pc.Pipeline.Id, Kind: "BARRIER", Epoch: pc.Pipeline.Parameters.PositionEpoch}
	job, err := n.encoder.Build(runtimev1alpha1.KindControl, pc.Pipeline.Id, revision, control, iproto.ControlRoute(pc.Pipeline.Id), pc.Token, "")
	if err != nil {
		return responseMessage{err: err}
	}
	err = publication.NewSender(publisher).Publish(bounded, job.Route, job.Body)
	if err != nil {
		return responseMessage{err: err}
	}
	select {
	case result := <-reply:
		if err := bounded.Err(); err != nil {
			return responseMessage{err: err}
		}
		result.checkpointMarker = append([]byte(nil), job.Body...)
		return result
	case <-bounded.Done():
		return responseMessage{err: bounded.Err()}
	}
}

// ensureControlMirror establishes the current control state for a newly assigned stage.
func (n *runtimeOwner) ensureControlMirror(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision, generation uint64, leadership string) responseMessage {
	// Barrier and any subsequent QUERY share one total synchronization budget.
	bounded, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	current := n.awaitControlBarrier(bounded, pc, revision, n.bus, true)
	if current.err != nil || (current.control.Initialized && current.control.Generation >= generation) {
		return current
	}
	id := metav1.NewID()
	reply := make(chan responseMessage, 1)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		n.submit(cleanup, requestMessage{kind: "control-forget", control: &runtimev1alpha1.PipelineControl{Id: id}})
	}()
	expires, _ := bounded.Deadline()
	registered := n.submit(bounded, requestMessage{kind: "control-register", control: &runtimev1alpha1.PipelineControl{Id: id}, controlWait: reply, controlExpiresAt: expires})
	if registered.err != nil {
		return registered
	}
	query := &runtimev1alpha1.PipelineControl{Id: id, Kind: "QUERY", PipelineId: pc.Pipeline.Id, Epoch: pc.Pipeline.Parameters.PositionEpoch, Generation: generation, Leadership: leadership, SourceId: workermodel.SourceID(pc)}
	envelope, err := n.encoder.Envelope(runtimev1alpha1.KindControl, pc.Pipeline.Id, revision, query)
	if err == nil {
		err = n.publish(bounded, iproto.ControlRoute(pc.Pipeline.Id), envelope, pc.Token)
	}
	if err != nil {
		return responseMessage{err: err}
	}
	select {
	case result := <-reply:
		if err := bounded.Err(); err != nil {
			return responseMessage{err: err}
		}
		return result
	case <-bounded.Done():
		return responseMessage{err: bounded.Err()}
	}
}

func (n *runtimeOwner) handleControlRequest(ctx context.Context, request requestMessage) bool {
	switch request.kind {
	case "claim-register":
		if !n.acceptsRevision(request.control.GetPipelineId(), request.revision) {
			request.respond(responseMessage{err: errors.New("selector configuration was superseded")})
			break
		}
		n.claims[request.control.Id] = fileinventory.CopyControl(request.control)
		n.waits["claim/"+request.control.Id] = request.controlWait
		request.respond(responseMessage{})
	case "claim-forget":
		delete(n.claims, request.control.Id)
		delete(n.waits, "claim/"+request.control.Id)
		request.respond(responseMessage{})
	case "checkpoint-recover":
		result := n.restoreCheckpoint(request)
		if result.err == nil {
			// A retained COMMIT can drain the final batch without another live
			// COMMIT arriving. Recheck only after reconciliation is durable.
			n.finishConfigTransition(ctx)
			result.err = n.publishWindowHead(ctx, request.pipeline)
		}
		request.respond(result)
	case "control-register", "checkpoint-register":
		if !request.controlExpiresAt.IsZero() && !time.Now().Before(request.controlExpiresAt) {
			request.respond(responseMessage{err: context.DeadlineExceeded})
			break
		}
		prefix := "control/"
		if request.kind == "checkpoint-register" {
			prefix = "checkpoint-control/"
		}
		n.waits[prefix+request.control.Id] = request.controlWait
		request.respond(responseMessage{})
	case "control-forget":
		delete(n.waits, "control/"+request.control.Id)
		delete(n.waits, "checkpoint-control/"+request.control.Id)
		request.respond(responseMessage{})
	default:
		return false
	}
	return true
}

// handleControlEnvelope applies one pipeline control. A control that is malformed,
// or that no revision of this node can apply, fails permanently: it is rejected and
// the control queue, which every pipeline of the node shares, goes on. Failures that
// depend on the node's configuration, which may still be on its way, stay retryable.
func (n *runtimeOwner) handleControlEnvelope(ctx context.Context, envelope *runtimev1alpha1.Envelope) error {
	var c = &runtimev1alpha1.PipelineControl{}
	if err := envelope.DecodePayload(c); err != nil {
		return transport.Permanent(err)
	}
	if !metav1.ValidID(c.Id) || c.PipelineId != envelope.PipelineId || !metav1.ValidID(c.PipelineId) {
		return transport.Permanent(errors.New("invalid pipeline control identity"))
	}
	pc, known := n.pipeline(c.PipelineId, 0)
	if !known || envelope.Revision > n.state.Config.Revision {
		if n.state.Config.Revision != 0 && envelope.Revision <= n.state.Config.Revision {
			return nil
		}
		return n.deferControl(envelope, time.Now())
	}
	if !envelope.Verify(pc.Token) {
		return errors.New("invalid pipeline control authentication")
	}
	if c.Epoch != pc.Pipeline.Parameters.PositionEpoch {
		return nil
	}
	authority := iproto.CloneMessage(pc)
	if c.Kind == "CLAIM" || c.Kind == "COMMIT" || c.Kind == iproto.ControlCommitFailed || c.Kind == "STATE" || c.Kind == iproto.ControlReceiptJobDone {
		if historical, exists := n.pipeline(c.PipelineId, envelope.Revision); exists {
			authority = iproto.CloneMessage(historical)
		} else {
			return errors.New("unknown pipeline control configuration revision")
		}
	}
	allowed := false
	switch c.Kind {
	case "CLAIM", "STATE", iproto.ControlReceiptJobDone:
		allowed = slices.Contains(authority.Pipeline.SelectNodes, envelope.NodeId)
	case "COMMIT", iproto.ControlCommitFailed, "CLAIM_ACK", "CLAIM_REJECT":
		allowed = slices.Contains(authority.Pipeline.LoadNodes, envelope.NodeId)
	case "BARRIER", "QUERY":
		allowed = slices.Contains(pc.Pipeline.SelectNodes, envelope.NodeId) || slices.Contains(pc.Pipeline.LoadNodes, envelope.NodeId)
	default:
		return transport.Permanent(errors.New("unsupported pipeline control"))
	}
	if !allowed {
		return errors.New("pipeline control sender is not assigned")
	}
	if c.SnapshotGeneration > c.Generation || (c.SnapshotGeneration != 0 && c.Kind != "CLAIM" && c.Kind != "STATE" && c.Kind != iproto.ControlReceiptJobDone) {
		return transport.Permanent(errors.New("invalid snapshot receipt generation"))
	}
	if c.Kind == iproto.ControlReceiptJobDone {
		return n.keepReceiptJobDone(pc, authority, c)
	}
	if c.Kind == "CLAIM_ACK" || c.Kind == "CLAIM_REJECT" {
		if err := n.handleClaimResponse(envelope, c, pc); err != nil {
			return err
		}
		// A loader rejection may prove that every retained batch committed.
		// The owner must complete a stopped transition after saving that proof.
		n.finishConfigTransition(ctx)
		return nil
	}
	if err := fileinventory.Validate(c.FileInventory, false); err != nil {
		return transport.Permanent(err)
	}
	if err := fileinventory.Validate(c.FileChanges, true); err != nil {
		return transport.Permanent(err)
	}
	if (len(c.FileInventory) > 0 || len(c.FileChanges) > 0) && !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "FILE") {
		return errors.New("file inventory requires a file selector")
	}
	if c.Kind == "COMMIT" && len(c.FileInventory) > 0 || c.Kind != "COMMIT" && len(c.FileChanges) > 0 {
		return transport.Permanent(errors.New("invalid file inventory control kind"))
	}
	for key := range c.FileChanges {
		pairID, _, _ := strings.Cut(key, "/")
		if !slices.ContainsFunc(authority.Pairs, func(pair *runtimev1alpha1.PairConfig) bool { return pair.Pair.Id == pairID }) {
			return errors.New("file inventory mapping is not assigned")
		}
	}
	current := iproto.CloneMessage(n.state.Controls[c.PipelineId])
	if c.Kind == "QUERY" {
		if !current.Initialized || current.Generation != c.Generation || current.Leadership != c.Leadership || !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) {
			return nil
		}
		state := iproto.CloneMessage(current)
		state.Id = c.Id
		state.Kind = "STATE"
		response, err := n.encoder.Envelope(runtimev1alpha1.KindControl, c.PipelineId, n.state.Config.Revision, state)
		if err != nil {
			return err
		}
		return n.persistPublication(iproto.ControlRoute(c.PipelineId), response, pc.Token, "")
	}
	if c.Kind == "BARRIER" {
		if waiting := n.waits["checkpoint-control/"+c.Id]; waiting != nil {
			delete(n.waits, "checkpoint-control/"+c.Id)
			// Checkpoint compaction only needs the authenticated control mirror.
			// Copying a full-sync Pending batch here amplifies every maintenance
			// round into another complete row-data allocation on the owner.
			select {
			case waiting <- (responseMessage{control: current}).owned():
			default:
			}
		}
		if waiting := n.waits["control/"+c.Id]; waiting != nil {
			delete(n.waits, "control/"+c.Id)
			cfg := pc
			pending := n.state.Pending[c.PipelineId]
			window := make([]*datav1alpha1.DataBatch, 0, len(n.state.Windows[c.PipelineId]))
			for _, entry := range n.state.Windows[c.PipelineId] {
				window = append(window, entry.Batch)
			}
			select {
			case waiting <- (responseMessage{cfg: cfg, control: current, position: n.state.Positions[c.PipelineId], pending: pending, window: window}).owned():
			default:
			}
		}
		return nil
	}
	if c.SourceId != workermodel.SourceID(pc) {
		return errors.New("pipeline control source differs from configured source")
	}
	switch c.Kind {
	case iproto.ControlCommitFailed:
		return n.failWindowBatch(ctx, c)
	case "STATE":
		if !c.Initialized || c.Generation == 0 || !metav1.ValidID(c.Leadership) {
			return transport.Permanent(errors.New("invalid selector state mirror"))
		}
		if c.WindowSequence != 0 && (!authority.TargetOrdered || !metav1.ValidID(c.BatchId)) {
			return transport.Permanent(errors.New("invalid ordered selector state mirror"))
		}
		if current.Initialized {
			if c.Generation < current.Generation {
				return nil
			}
			if c.Generation == current.Generation && (c.Leadership != current.Leadership || !positionAtLeast(c.Position, current.Position)) {
				return nil
			}
			if c.Generation == current.Generation && c.SnapshotGeneration != current.SnapshotGeneration {
				return transport.Permanent(errors.New("selector state changed the snapshot receipt generation"))
			}
			if c.Generation == current.Generation && c.WindowSequence < current.WindowSequence {
				return nil
			}
			if c.Generation == current.Generation && c.WindowSequence != 0 && c.WindowSequence == current.WindowSequence && (c.BatchId != current.BatchId || !current.Position.Equal(c.Position)) {
				return transport.Permanent(errors.New("ordered selector state conflicts with the committed sequence"))
			}
			if c.Generation > current.Generation && !positionAtLeast(c.Position, current.Position) {
				// Within an epoch the mirror's position only moves forward: a state that is
				// behind it now stays behind it, however often it is delivered.
				return transport.Permanent(errCheckpointRewind)
			}
			if snapshotFenceRetired(current, c.SnapshotGeneration) {
				return transport.Permanent(errSnapshotFenceRetired)
			}
		}
		if c.Generation > current.Generation && envelope.NodeId != n.config.GetId() {
			n.releaseForeignWindow(c.PipelineId)
		}
		position, positioned := n.state.Positions[c.PipelineId]
		unchanged := positioned && position.Equal(c.Position) && sameControlAuthority(current, c)
		outboxSize := len(n.state.Outbox)
		n.state.Controls[c.PipelineId] = iproto.CloneMessage(c)
		n.pruneFencedPublications(c)
		n.state.Positions[c.PipelineId] = iproto.CloneMessage(c.Position)
		// Recovery may retain old-generation data even with the same mirror.
		// Pruning always runs; only a complete no-op can skip the snapshot.
		if pruned := n.reconcileOrderedReady(c); pruned || !unchanged || len(n.state.Outbox) != outboxSize {
			if err := n.save(); err != nil {
				return err
			}
		}
		n.replayControls(ctx)
		if waiting := n.waits["control/"+c.Id]; waiting != nil {
			delete(n.waits, "control/"+c.Id)
			select {
			case waiting <- responseMessage{control: fileinventory.CopyControl(n.state.Controls[c.PipelineId])}:
			default:
			}
		}
		return nil
	case "CLAIM":
		if c.Generation == 0 || c.WindowSequence != 0 || !metav1.ValidID(c.Leadership) || !c.Initialized {
			return errors.New("invalid selector claim")
		}
		if current.Initialized && c.Generation < current.Generation {
			return n.sendClaimResult(pc, envelope.Revision, c, current, false)
		}
		if current.Initialized && c.Generation == current.Generation {
			if c.Leadership != current.Leadership {
				return n.sendClaimResult(pc, envelope.Revision, c, current, false)
			}
			if c.SnapshotGeneration != current.SnapshotGeneration {
				return transport.Permanent(errors.New("selector claim changed the snapshot receipt generation"))
			}
			return n.sendClaimResult(pc, envelope.Revision, c, current, true)
		}
		// A new owner resumes the last confirmed checkpoint, never its local head.
		if current.Initialized && (!positionAtLeast(c.Position, current.Position) || snapshotFenceRetired(current, c.SnapshotGeneration)) {
			return n.sendClaimResult(pc, envelope.Revision, c, current, false)
		}
		if envelope.NodeId != n.config.GetId() {
			n.releaseForeignWindow(c.PipelineId)
		}
		n.state.Controls[c.PipelineId] = iproto.CloneMessage(c)
		n.pruneFencedPublications(c)
		n.state.Positions[c.PipelineId] = iproto.CloneMessage(c.Position)
		n.reconcileOrderedReady(c)
		if err := n.save(); err != nil {
			return err
		}
		n.replayControls(ctx)
		return n.sendClaimResult(pc, envelope.Revision, c, c, true)
	case "COMMIT":
		if current.Initialized {
			if c.Generation != current.Generation || c.Leadership != current.Leadership {
				return nil
			}
			if !positionAtLeast(c.Position, current.Position) {
				return nil
			}
		} else if c.Generation != 0 {
			return n.deferControl(envelope, time.Now())
		}
		if !metav1.ValidID(c.BatchId) {
			return errors.New("invalid committed batch identity")
		}
		duplicate := current.BatchId == c.BatchId && current.Position.Equal(c.Position)
		if c.WindowSequence != 0 {
			if !authority.TargetOrdered || c.Generation == 0 {
				return transport.Permanent(errors.New("ordered commit requires a fenced ordered pipeline"))
			}
			if c.WindowSequence < current.WindowSequence {
				return nil
			}
			if c.WindowSequence == current.WindowSequence && !duplicate {
				return transport.Permanent(errors.New("ordered commit conflicts with the committed sequence"))
			}
			if c.WindowSequence > current.WindowSequence && c.WindowSequence-current.WindowSequence != 1 {
				return errors.New("ordered commit has an uncommitted predecessor")
			}
			duplicate = duplicate && current.WindowSequence == c.WindowSequence
		} else if current.WindowSequence != 0 {
			return transport.Permanent(errors.New("unsequenced commit in ordered window"))
		}
		if duplicate && !n.pendingBatch(c.BatchId) {
			if waiting := n.waits[c.BatchId]; waiting != nil {
				delete(n.waits, c.BatchId)
				select {
				case waiting <- responseMessage{}:
				default:
				}
			}
			return n.publishWindowHead(ctx, c.PipelineId)
		}
		entries := n.state.Windows[c.PipelineId]
		if len(entries) > 0 && entries[0].Batch.Id != c.BatchId {
			// Recovery may already have retired this committed prefix. Ignore
			// its delayed duplicate without advancing state, while a batch still
			// retained behind the head remains a genuine ordering violation.
			if positionAtLeast(current.Position, c.Position) && !slices.ContainsFunc(entries, func(entry PendingWindowBatch) bool { return entry.Batch.Id == c.BatchId }) {
				return nil
			}
			return errors.New("load committed outside ordered source window")
		}
		if len(entries) > 0 {
			head := entries[0]
			if head.Batch.Stage == "extract" || head.Batch.WindowSequence != c.WindowSequence || head.Batch.Windowed && c.WindowSequence == 0 && !head.Loading ||
				head.Batch.Generation != c.Generation || head.Batch.Leadership != c.Leadership ||
				!head.Batch.Position.Equal(c.Position) {
				return transport.Permanent(errors.New("commit does not match the dispatched window head"))
			}
		}
		if !duplicate {
			updated, applyErr := fileinventory.Apply(current, c.FileChanges)
			if applyErr != nil {
				return applyErr
			}
			current = iproto.CloneMessage(updated)
			current.Position = iproto.CloneMessage(c.Position)
			current.Epoch = c.Epoch
			current.SourceId = c.SourceId
			current.PipelineId = c.PipelineId
			current.Initialized = true
			current.BatchId = c.BatchId
			current.WindowSequence = c.WindowSequence
			n.state.Controls[c.PipelineId] = iproto.CloneMessage(current)
			if c.Position.GetFile() != "" || c.Position.GetGtid() != "" {
				n.state.Positions[c.PipelineId] = iproto.CloneMessage(c.Position)
			}
		}
		// A resumed source may re-admit an already confirmed batch. Retire
		// its durable window before acknowledging the new completion waiter.
		pending, exists := n.state.Pending[c.PipelineId]
		completed := exists && pending.Id == c.BatchId && pending.Epoch == c.Epoch
		if completed {
			delete(n.state.Pending, c.PipelineId)
		}
		if n.state.LoadFailureBatch == c.BatchId {
			n.state.LoadFailureBatch = ""
		}
		n.completeBatchPublications(c.BatchId)
		if err := n.commitWindow(c); err != nil {
			return err
		}
		n.reconcileOrderedReady(current)
		started := time.Now()
		err := n.save()
		if completed {
			workermodel.Trace(ctx, pending, "checkpoint", "saved", started, 0, nil, err)
		}
		if err != nil {
			return err
		}
		// The commit is durable above; the status report and the next window
		// head share one more save instead of one each.
		return n.batchSaves(false, func() error {
			if completed {
				if waiting := n.waits[pending.Id]; waiting != nil {
					delete(n.waits, pending.Id)
					select {
					case waiting <- responseMessage{}:
					default:
					}
				}
				status := "running"
				if !strings.EqualFold(pc.Channel.Status, "START") {
					status = "stopped"
					if strings.EqualFold(pc.Channel.Status, "PAUSE") {
						status = "paused"
					}
				}
				n.report(ctx, runtimev1alpha1.KindStatus, c.PipelineId, &telemetryv1alpha1.NodeStatus{PipelineId: c.PipelineId, Stage: "select", Status: status, Position: n.state.Positions[c.PipelineId], At: metav1.Timestamp(time.Now().UTC())})
			}
			n.finishConfigTransition(ctx)
			return n.publishWindowHead(ctx, c.PipelineId)
		})
	}
	return nil
}

func (n *runtimeOwner) finishConfigTransition(ctx context.Context) {
	if n.transition == nil || !n.transitionReady {
		return
	}
	for id := range n.state.Pending {
		pc, exists := n.pipeline(id, 0)
		if !exists || !strings.EqualFold(pc.Channel.Status, "START") {
			return
		}
	}
	for id, entries := range n.state.Windows {
		pc, exists := n.pipeline(id, 0)
		if len(entries) > 0 && (!exists || !strings.EqualFold(pc.Channel.Status, "START")) {
			return
		}
	}
	envelope := iproto.CloneMessage(n.transition)
	n.transition = nil
	n.transitionReady = false
	for _, pc := range n.state.Config.Pipelines {
		if strings.EqualFold(pc.Channel.Status, "START") {
			continue
		}
		status := "stopped"
		if strings.EqualFold(pc.Channel.Status, "PAUSE") {
			status = "paused"
		}
		stages := []string{"select", "extract", "transform", "load"}
		for _, stage := range stages {
			nodes := stagetask.Nodes(pc, stage)
			if stage == "select" {
				nodes = pc.Pipeline.SelectNodes
			}
			if !slices.Contains(nodes, n.config.GetId()) {
				continue
			}
			n.report(ctx, runtimev1alpha1.KindStatus, pc.Pipeline.Id, &telemetryv1alpha1.NodeStatus{NodeId: n.config.GetId(), PipelineId: pc.Pipeline.Id, Stage: stage, Status: status, Position: n.state.Positions[pc.Pipeline.Id], At: metav1.Timestamp(time.Now().UTC())})
		}
	}
	n.report(ctx, runtimev1alpha1.KindConfigAck, "", &runtimev1alpha1.Ack{Id: envelope.Id, Revision: envelope.Revision, Success: true})
}

func (n *runtimeOwner) resetEpochs(old, next *runtimev1alpha1.RuntimeConfig) {
	for _, pc := range next.Pipelines {
		changed := false
		for _, previous := range old.Pipelines {
			if previous.Pipeline.Id == pc.Pipeline.Id {
				changed = previous.Pipeline.Parameters.PositionEpoch != pc.Pipeline.Parameters.PositionEpoch || workermodel.SourceID(previous) != workermodel.SourceID(pc)
				break
			}
		}
		if !changed {
			continue
		}
		id := pc.Pipeline.Id
		if pending, exists := n.state.Pending[id]; exists {
			if waiting := n.waits[pending.Id]; waiting != nil {
				delete(n.waits, pending.Id)
				select {
				case waiting <- responseMessage{err: errors.New("pipeline position epoch changed")}:
				default:
				}
			}
		}
		delete(n.state.Positions, id)
		delete(n.state.ReplayWindows, id)
		delete(n.state.Pending, id)
		delete(n.state.Controls, id)
		delete(n.state.Windows, id)
		delete(n.state.OrderedReady, id)
		for key, job := range n.state.Outbox {
			envelope, err := runtimev1alpha1.DecodeEnvelope(job.Body)
			if err == nil && envelope.PipelineId == id && envelope.Kind == runtimev1alpha1.KindData {
				delete(n.state.Outbox, key)
				delete(n.publishedAt, key)
			}
		}
		// Old epoch journals remain in the bounded index until normal eviction.
		// Their immutable bodies may only be deleted after the index is durable;
		// the stage epoch guard prevents their replay under the new configuration.
	}
}

func (n *runtimeOwner) replayControls(ctx context.Context) {
	entries := make([]replayEntry, 0, len(n.state.DeferredControls))
	for key, body := range n.state.DeferredControls {
		envelope, err := runtimev1alpha1.DecodeEnvelope(body)
		if err != nil {
			delete(n.state.DeferredControls, key)
			continue
		}
		var c = &runtimev1alpha1.PipelineControl{}
		if envelope.DecodePayload(c) != nil {
			delete(n.state.DeferredControls, key)
			continue
		}
		entries = append(entries, replayEntry{key, envelope, c})
	}
	// Wall clocks on different nodes do not define causal order, and the map
	// that the controls are kept in has none. Replay claims and state mirrors
	// before commits within each epoch/generation, and the commits in the order
	// of their positions (see replayEntry.compare); monotonic positions fence
	// duplicate commits regardless of their original delivery order.
	sortReplayEntries(entries)
	for _, entry := range entries {
		if entry.envelope.Revision > n.state.Config.Revision {
			continue
		}
		delete(n.state.DeferredControls, entry.key)
		// The authenticated owner path applies the same validation as live delivery.
		if err := n.handleControlEnvelope(ctx, entry.envelope); err != nil {
			n.report(ctx, runtimev1alpha1.KindLog, entry.envelope.PipelineId, &telemetryv1alpha1.LogRecord{Id: metav1.NewID(), Level: "warn", Message: "deferred pipeline control rejected", Fields: map[string]string{"reason": fmt.Sprint(err)}, At: metav1.Timestamp(time.Now().UTC())})
		}
	}
}

// sameControlAuthority compares control ownership independently of query correlation and message kind.
func sameControlAuthority(left, right *runtimev1alpha1.PipelineControl) bool {
	right = iproto.CloneMessage(right)
	left = iproto.CloneMessage(left)

	left.Id, left.Kind, right.Id, right.Kind = "", "", "", ""
	return proto.Equal(left, right)
}

// positionAtLeast checks GTID containment or compares binlog file and offset when GTIDs are
// absent. Non-numeric filenames use lexical ordering.
func positionAtLeast(next, prior *corev1alpha1.Position) bool {
	if prior.GetGtid() != "" {
		if next.GetGtid() == "" {
			return false
		}
		a, err := mysql.ParseGTIDSet("mysql", next.GetGtid())
		if err != nil {
			return false
		}
		b, err := mysql.ParseGTIDSet("mysql", prior.GetGtid())
		return err == nil && a.Contain(b)
	}
	if prior.GetFile() == "" {
		return true
	}
	if next.GetFile() == "" {
		return false
	}
	nextBase, nextNumber := splitBinlogName(next.GetFile())
	priorBase, priorNumber := splitBinlogName(prior.GetFile())
	return cmp.Or(
		strings.Compare(nextBase, priorBase),
		cmp.Compare(nextNumber, priorNumber),
		cmp.Compare(next.GetOffset(), prior.GetOffset()),
	) >= 0
}
