package node

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"xdts.io/mysql/internal/iproto"
	stagetask "xdts.io/mysql/internal/node/stage"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// PendingWindowBatch retains one ordered source batch and its prepared body.
// +k8s:deepcopy-gen=true
type PendingWindowBatch struct {
	Batch    *datav1alpha1.DataBatch `json:"batch"`
	Prepared []byte                  `json:"prepared,omitempty"`
	Loading  bool                    `json:"loading"`
}

func (n *runtimeOwner) handleWindowRequest(ctx context.Context, request requestMessage) bool {
	if request.kind == "window-reserve" {
		request.respond(n.startWindowBatch(request))
		return true
	}
	if request.kind != "window-outbound" {
		return false
	}
	started := time.Now()
	result := n.startWindowBatch(request)
	workermodel.Trace(ctx, request.batch, "dispatch", "queued", started, 0, nil, result.err)
	if request.accepted != nil {
		select {
		case request.accepted <- result:
		default:
		}
	}
	if result.err != nil {
		request.respond(result)
	}
	return true
}
func (n *runtimeOwner) startWindowBatch(request requestMessage) responseMessage {
	if !n.acceptsRevision(request.batch.GetPipelineId(), request.revision) {
		return responseMessage{err: errors.New("source configuration was superseded")}
	}
	current, exists := n.pipeline(request.batch.PipelineId, 0)
	if !exists {
		return responseMessage{err: errors.New("unknown source pipeline")}
	}
	control := iproto.CloneMessage(n.state.Controls[request.batch.PipelineId])
	if !control.Initialized || control.Generation != request.control.Generation || control.Leadership != request.control.Leadership || control.Epoch != request.control.Epoch {
		return responseMessage{err: errors.New("source leadership was superseded")}
	}
	batch := request.batch
	entries := n.state.Windows[batch.PipelineId]
	index := slices.IndexFunc(entries, func(entry PendingWindowBatch) bool { return entry.Batch.Id == batch.Id })
	if index >= 0 {
		original := entries[index].Batch
		if !original.Position.Equal(batch.Position) || original.FullSyncId != batch.FullSyncId {
			return responseMessage{err: errors.New("batch does not match the reserved source position")}
		}
		// Retained transform batches already contain the original Lua output.
		if original.Stage == "transform" {
			batch = original.DeepCopy()
		}
		batch.Revision = original.Revision
	} else {
		if request.kind != "window-reserve" {
			return responseMessage{err: errors.New("extracted batch has no reserved source position")}
		}
		if len(entries) >= int(max(1, current.Pipeline.Parameters.Parallelism)) {
			return responseMessage{err: errors.New("pipeline pending window is full")}
		}
		batch.Revision = request.revision
	}
	batch.Windowed = true
	batch.Origin = n.config.GetId()
	batch.Epoch = control.Epoch
	batch.Generation = control.Generation
	batch.Leadership = control.Leadership
	pc, exists := n.pipeline(batch.PipelineId, batch.Revision)
	if !exists {
		return responseMessage{err: errors.New("unknown pending pipeline revision")}
	}
	if request.kind == "window-reserve" {
		sequence, err := windowSequence(current.TargetOrdered && pc.TargetOrdered && control.Generation != 0, control, entries, index)
		if err != nil {
			return responseMessage{err: err}
		}
		batch.WindowSequence = sequence
	} else {
		batch.WindowSequence = entries[index].Batch.WindowSequence
	}
	if request.kind == "window-reserve" {
		// Select alone appends entries. A crash before Extract finishes leaves
		// a raw batch, so recovery can restart precisely at the missing stage.
		if index < 0 {
			if _, err := n.encoder.Envelope(runtimev1alpha1.KindData, batch.PipelineId, batch.Revision, batch); err != nil {
				return responseMessage{err: err}
			}
			n.state.Windows[batch.PipelineId] = append(entries, PendingWindowBatch{Batch: batch})
			if len(entries) == 0 {
				n.state.Pending[batch.PipelineId] = batch
			}
			return responseMessage{err: n.save()}
		} else if original := entries[index].Batch; original.WindowSequence != batch.WindowSequence || original.Generation != batch.Generation || original.Leadership != batch.Leadership {
			// A fresh claim numbers the retained suffix again. Readers cannot
			// publish using the old owner's sequence or prepared output.
			entries[index] = PendingWindowBatch{Batch: batch}
			if index == 0 {
				n.state.Pending[batch.PipelineId] = batch
			}
			return responseMessage{err: n.save()}
		}
		return responseMessage{}
	}
	if batch.Stage != "transform" {
		return responseMessage{err: errors.New("expected an extracted batch")}
	}
	archive, items, err := n.prepareFullSyncExtract(pc, batch)
	if err != nil {
		return responseMessage{err: err}
	}
	envelope, err := n.encoder.Envelope(runtimev1alpha1.KindData, batch.PipelineId, batch.Revision, batch)
	if err != nil {
		return responseMessage{err: err}
	}
	job, _, err := n.stagePublication(iproto.PipelineDataRoute(batch.PipelineId), envelope, pc.Token, batch.Id)
	if err != nil {
		return responseMessage{err: err}
	}
	entries[index] = PendingWindowBatch{Batch: batch}
	n.state.Pending[batch.PipelineId] = entries[0].Batch
	if len(items) > 0 {
		n.state.FullSync[archive.CommandID] = archive
	}
	// Extract output, the window entry, and its publication share one commit.
	if err := n.saveWith(items...); err != nil {
		return responseMessage{err: err}
	}
	n.waits[batch.Id] = request.reply
	n.enqueue(job)
	return responseMessage{}
}

func windowSequence(ordered bool, control *runtimev1alpha1.PipelineControl, entries []PendingWindowBatch, index int) (uint64, error) {
	if !ordered {
		return 0, nil
	}
	if index < 0 {
		index = len(entries)
	}
	sequence := control.WindowSequence
	if index > 0 {
		previous := entries[index-1].Batch
		if previous.Generation != control.Generation || previous.Leadership != control.Leadership || previous.WindowSequence == 0 {
			return 0, errors.New("ordered batch predecessor has not been reserved")
		}
		sequence = previous.WindowSequence
	}
	if sequence == ^uint64(0) {
		return 0, errors.New("ordered window sequence exhausted")
	}
	return sequence + 1, nil
}

// handlePreparedBatch returns transformed data to the selector's ordered window.
func (n *runtimeOwner) handlePreparedBatch(ctx context.Context, envelope *runtimev1alpha1.Envelope) error {
	pc, exists := n.pipeline(envelope.PipelineId, envelope.Revision)
	if !exists || !envelope.Verify(pc.Token) {
		return errors.New("invalid prepared batch authentication")
	}
	current, exists := n.pipeline(envelope.PipelineId, 0)
	if !exists {
		return errors.New("unknown prepared pipeline")
	}
	if !slices.Contains(stagetask.Nodes(pc, "transform"), envelope.NodeId) && !slices.Contains(stagetask.Nodes(current, "transform"), envelope.NodeId) {
		return errors.New("prepared sender is not a transform node")
	}
	var batch = &datav1alpha1.DataBatch{}
	if err := envelope.DecodePayload(batch); err != nil {
		return err
	}
	if !batch.Windowed || batch.WindowSequence != 0 || batch.Stage != "ready" || batch.PipelineId != envelope.PipelineId || batch.Revision != envelope.Revision || batch.Origin != n.config.GetId() {
		return errors.New("invalid prepared batch identity")
	}
	control := iproto.CloneMessage(n.state.Controls[batch.PipelineId])
	if batch.Epoch != control.Epoch || batch.Generation != control.Generation || batch.Leadership != control.Leadership {
		return nil
	}
	entries := n.state.Windows[batch.PipelineId]
	index := slices.IndexFunc(entries, func(p PendingWindowBatch) bool { return p.Batch.Id == batch.Id })
	if index < 0 {
		return nil
	}
	// The COMMIT that follows the load carries the position of the batch that was loaded, and the
	// load of a full sync's batch is allowed on a stopped channel by the full sync it belongs to.
	// Both come from this body, so it must be the batch that was retained: the transform changes
	// the events, not where they were read or which run they belong to. The retained batch cannot
	// change under its ID, so no redelivery can make a body that disagrees with it right.
	retained := entries[index].Batch
	if retained.Stage != "transform" || retained.WindowSequence != 0 || retained.Revision != batch.Revision || retained.Generation != batch.Generation || retained.Leadership != batch.Leadership || !batch.Position.Equal(retained.Position) || batch.FullSyncId != retained.FullSyncId {
		return transport.Permanent(errors.New("prepared batch does not match the retained window batch"))
	}
	body, err := envelope.Marshal()
	if err != nil {
		return err
	}
	entries[index].Prepared = body
	n.state.Windows[batch.PipelineId] = entries
	// The prepared body and the load publication become durable in one save.
	return n.batchSaves(true, func() error { return n.publishWindowHead(ctx, batch.PipelineId) })
}
func (n *runtimeOwner) publishWindowHead(_ context.Context, pipeline string) error {
	entries := n.state.Windows[pipeline]
	if len(entries) == 0 || entries[0].Loading || len(entries[0].Prepared) == 0 {
		return nil
	}
	current, exists := n.pipeline(pipeline, 0)
	if !exists {
		return errors.New("unknown current pipeline")
	}
	// A full sync runs on a stopped channel, so its window is the exception.
	if current.Channel.Status != "START" && entries[0].Batch.FullSyncId == "" {
		return nil // The stopped source drains its retained window serially.
	}
	head, control := entries[0].Batch, n.state.Controls[pipeline]
	if head.WindowSequence != 0 {
		return nil // The target already owns the ordered Load coordination.
	}
	if !slices.Contains(current.Pipeline.SelectNodes, n.config.GetId()) || head.Origin != n.config.GetId() ||
		head.Epoch != control.GetEpoch() || head.Generation != control.GetGeneration() || head.Leadership != control.GetLeadership() {
		return nil // A new claim must re-admit any retained batch from an older owner.
	}
	prepared, err := runtimev1alpha1.DecodeEnvelope(entries[0].Prepared)
	if err != nil {
		return err
	}
	var batch = &datav1alpha1.DataBatch{}
	if err = prepared.DecodePayload(batch); err != nil {
		return err
	}
	pc, exists := n.pipeline(pipeline, batch.Revision)
	if !exists {
		return errors.New("unknown prepared pipeline configuration")
	}
	batch.Stage = "load"
	envelope, err := n.encoder.Envelope(runtimev1alpha1.KindData, pipeline, batch.Revision, batch)
	if err != nil {
		return err
	}
	// Save the load gate together with its durable publication. Retrying the
	// same head may republish; the target receipt makes that side effect idempotent.
	entries[0].Loading = true
	n.state.Windows[pipeline] = entries
	if err = n.persistPublication(iproto.PipelineDataRoute(pipeline), envelope, pc.Token, batch.Id); err != nil {
		// Encoding or outbox backpressure can fail before save() has a chance
		// to restore the persisted snapshot. Leave the load gate retryable.
		latest := n.state.Windows[pipeline]
		if len(latest) > 0 && latest[0].Batch.Id == batch.Id {
			latest[0].Loading = false
			n.state.Windows[pipeline] = latest
		}
		return err
	}
	return nil
}
func (n *runtimeOwner) commitWindow(control *runtimev1alpha1.PipelineControl) error {
	entries := n.state.Windows[control.PipelineId]
	if len(entries) == 0 {
		return nil
	}
	if entries[0].Batch.Id != control.BatchId {
		return errors.New("load committed outside ordered source window")
	}
	entries = entries[1:]
	if len(entries) == 0 {
		delete(n.state.Windows, control.PipelineId)
		delete(n.state.Pending, control.PipelineId)
	} else {
		n.state.Windows[control.PipelineId] = entries
		n.state.Pending[control.PipelineId] = entries[0].Batch
	}
	return nil
}

func (n *runtimeOwner) enqueueWindow(ctx context.Context, batch *datav1alpha1.DataBatch, revision uint64, control *runtimev1alpha1.PipelineControl) (<-chan responseMessage, error) {
	accepted := make(chan responseMessage, 1)
	completed := make(chan responseMessage, 1)
	request := (requestMessage{kind: "window-outbound", batch: batch, revision: revision, control: control, accepted: accepted, reply: completed}).owned()
	bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := n.dispatch(bounded, request); err != nil {
		return nil, err
	}
	select {
	case <-n.executionContext.Done():
		return nil, transport.ErrClosed
	case result := <-accepted:
		return completed, result.err
	case <-bounded.Done():
		return nil, bounded.Err()
	}
}

// failWindowBatch fails the source worker's wait for a batch the target gave up
// on, so the source re-emits the retained window without waiting for its window
// deadline. Notices from an older generation or leadership, for a batch that is
// not retained are ignored. Keep the retained batch ID even if no worker is
// waiting so a subsequent stop can explain why it is blocked.
func (n *runtimeOwner) failWindowBatch(ctx context.Context, c *runtimev1alpha1.PipelineControl) error {
	current := n.state.Controls[c.PipelineId]
	if !current.GetInitialized() || c.Generation != current.Generation || c.Leadership != current.Leadership {
		return nil
	}
	pending := n.state.Pending[c.PipelineId]
	if pending.GetId() != c.BatchId && !slices.ContainsFunc(n.state.Windows[c.PipelineId], func(p PendingWindowBatch) bool { return p.Batch.Id == c.BatchId }) {
		return nil
	}
	if n.state.LoadFailureBatch != c.BatchId {
		n.state.LoadFailureBatch = c.BatchId
		if err := n.save(); err != nil {
			return err
		}
		n.reportFullSyncLoadFailure(ctx, c.PipelineId)
	}
	waiting := n.waits[c.BatchId]
	if waiting == nil {
		return nil
	}
	delete(n.waits, c.BatchId)
	select {
	case waiting <- responseMessage{err: errors.New("target failed to load window batch")}:
	default:
	}
	slog.Warn("window batch failed on target", slog.String("pipeline_id", c.PipelineId), slog.String("batch_id", c.BatchId))
	return nil
}

// releaseForeignWindow releases the local window after another selector takes ownership.
func (n *runtimeOwner) releaseForeignWindow(pipeline string) {
	for _, entry := range n.state.Windows[pipeline] {
		if waiting := n.waits[entry.Batch.Id]; waiting != nil {
			delete(n.waits, entry.Batch.Id)
			select {
			case waiting <- responseMessage{err: errors.New("selector ownership transferred")}:
			default:
			}
		}
	}
	if pending, exists := n.state.Pending[pipeline]; exists {
		if waiting := n.waits[pending.Id]; waiting != nil {
			delete(n.waits, pending.Id)
			select {
			case waiting <- responseMessage{err: errors.New("selector ownership transferred")}:
			default:
			}
		}
	}
	delete(n.state.Windows, pipeline)
	delete(n.state.Pending, pipeline)
	for id, job := range n.state.Outbox {
		envelope, err := runtimev1alpha1.DecodeEnvelope(job.Body)
		if err == nil && envelope.Kind == runtimev1alpha1.KindData && envelope.PipelineId == pipeline {
			delete(n.state.Outbox, id)
			delete(n.publishedAt, id)
		}
	}
}
