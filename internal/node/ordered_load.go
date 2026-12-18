package node

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/stage"
	"xdts.io/mysql/internal/transport"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// The source admits at most 128 batches per pipeline. A transformed body can
// grow to the wire limit (64 MiB), so a fully expanded window can pin up to
// 8 GiB of bodies on disk. Bodies stay in the existing chunked journal.
const orderedLoadLimit = 128

// OrderedReadyBatch identifies a durable Transform output in the active fence.
type OrderedReadyBatch struct {
	StageKey   string `json:"stage_key"`
	Epoch      uint64 `json:"epoch"`
	Generation uint64 `json:"generation"`
	Leadership string `json:"leadership"`
}

func orderedBatchIdentity(batch *datav1alpha1.DataBatch) *datav1alpha1.DataBatch {
	return &datav1alpha1.DataBatch{
		Id: batch.Id, PipelineId: batch.PipelineId, Epoch: batch.Epoch,
		Generation: batch.Generation, Leadership: batch.Leadership,
		WindowSequence: batch.WindowSequence, Position: batch.Position, FullSyncId: batch.FullSyncId,
		SnapshotGeneration: batch.SnapshotGeneration,
	}
}

func (r OrderedReadyBatch) matches(control *runtimev1alpha1.PipelineControl) bool {
	return control.GetInitialized() && r.Epoch == control.GetEpoch() && r.Generation == control.GetGeneration() && r.Leadership == control.GetLeadership()
}

func (n *runtimeOwner) handleOrderedLoadRequest(request requestMessage) bool {
	switch request.kind {
	case "ordered-lookup":
		record, _, _, err := n.lookupOrderedTransform(request)
		request.respond(responseMessage{stageRecord: record, err: err})
	case "ordered-save":
		record, err := n.saveOrderedTransform(request)
		request.respond(responseMessage{stageRecord: record, err: err})
	case "ordered-next":
		request.respond(n.nextOrderedLoad(request.pipeline, request.stageKey))
	case "load-check":
		if request.batch.FullSyncId != "" {
			ready, err := n.checkCommandReceiptLoad(request.batch)
			if !ready || err != nil || request.batch.WindowSequence == 0 {
				request.respond(responseMessage{applied: ready, err: err})
				return true
			}
		}
		if request.batch.WindowSequence == 0 {
			request.respond(responseMessage{applied: n.checkReceiptLoad(request.batch)})
			return true
		}
		ready, err := n.checkOrderedLoad(request.batch)
		request.respond(responseMessage{applied: ready, err: err})
	default:
		return false
	}
	return true
}

func (n *runtimeOwner) saveOrderedTransform(request requestMessage) (journal.Record, error) {
	record, ready, admissible, err := n.lookupOrderedTransform(request)
	if err != nil || !admissible || len(record.Jobs) != 0 {
		return record, err
	}
	record, handled, err := n.commitStageWithTelemetry(request, &ready)
	if err != nil {
		return journal.Record{}, err
	}
	if !handled {
		return journal.Record{}, errors.New("ordered transform requires atomic journal admission")
	}
	return record, nil
}

func (n *runtimeOwner) lookupOrderedTransform(request requestMessage) (journal.Record, OrderedReadyBatch, bool, error) {
	batch := request.batch
	ready := OrderedReadyBatch{StageKey: request.stageKey, Epoch: batch.Epoch, Generation: batch.Generation, Leadership: batch.Leadership}
	control := n.state.Controls[batch.PipelineId]
	if !ready.matches(control) || batch.WindowSequence <= control.WindowSequence {
		return journal.Record{}, ready, false, nil // The batch was fenced out during Transform or admission.
	}
	if batch.WindowSequence-control.WindowSequence > orderedLoadLimit {
		return journal.Record{}, ready, false, transport.Permanent(errors.New("ordered transform exceeds the source window"))
	}
	if request.stageKey != stage.Key(batch, "transform") || !journal.ValidKey(request.stageKey) {
		return journal.Record{}, ready, false, errors.New("invalid ordered transform journal key")
	}
	if n.reconcileOrderedReady(control) {
		if err := n.save(); err != nil {
			return journal.Record{}, ready, false, err
		}
	}
	for seq, existing := range n.state.OrderedReady[batch.PipelineId] {
		if seq == batch.WindowSequence {
			if existing != ready {
				return journal.Record{}, ready, false, transport.Permanent(errors.New("ordered transforms conflict at the same sequence"))
			}
			if _, found := n.state.Stages[request.stageKey]; !found {
				return journal.Record{}, ready, false, errors.New("ordered transform journal index is missing")
			}
			record, err := n.lookupStageJournal(request.stageKey)
			return record, ready, true, err
		}
		if existing.StageKey == ready.StageKey {
			return journal.Record{}, ready, false, transport.Permanent(errors.New("ordered transform identity has multiple sequences"))
		}
	}
	return journal.Record{}, ready, true, nil
}

func (n *runtimeOwner) pinOrderedReady(batch *datav1alpha1.DataBatch, ready OrderedReadyBatch) {
	if n.state.OrderedReady == nil {
		n.state.OrderedReady = make(map[string]map[uint64]OrderedReadyBatch)
	}
	entries := n.state.OrderedReady[batch.PipelineId]
	if entries == nil {
		entries = make(map[uint64]OrderedReadyBatch)
		n.state.OrderedReady[batch.PipelineId] = entries
	}
	entries[batch.WindowSequence] = ready
}

// reconcileOrderedReady releases entries made obsolete by an authenticated
// control. The loader reads the new mirror through the serialized owner.
func (n *runtimeOwner) reconcileOrderedReady(control *runtimev1alpha1.PipelineControl) bool {
	pipeline := control.GetPipelineId()
	entries := n.state.OrderedReady[pipeline]
	changed := false
	for seq, ready := range entries {
		if !ready.matches(control) || seq <= control.GetWindowSequence() {
			delete(entries, seq)
			changed = true
		}
	}
	if changed {
		if len(entries) == 0 {
			delete(n.state.OrderedReady, pipeline)
		}
		n.notifyOrderedLoad(pipeline)
	}
	return changed
}

func (n *runtimeOwner) notifyOrderedLoad(pipeline string) {
	select {
	case n.orderedLoadWake[pipeline] <- struct{}{}:
	default:
	}
}

// nextOrderedLoad returns only the first uncommitted sequence. Once its COMMIT
// has been published, the loader waits for the local mirror to advance.
func (n *runtimeOwner) nextOrderedLoad(pipeline, published string) responseMessage {
	control := n.state.Controls[pipeline]
	entry := n.state.OrderedReady[pipeline][control.GetWindowSequence()+1]
	if entry.StageKey == "" || !entry.matches(control) {
		return responseMessage{}
	}
	if entry.StageKey == published {
		return responseMessage{stageKey: entry.StageKey}
	}
	record, found, err := n.journal.Read(entry.StageKey)
	if err != nil {
		return responseMessage{err: err}
	}
	if !found || len(record.Jobs) == 0 || record.Jobs[0].Route != iproto.PipelineDataRoute(pipeline) {
		return responseMessage{err: errors.New("ordered transform output is missing")}
	}
	record.Jobs = record.Jobs[:1:1]
	return responseMessage{stageKey: entry.StageKey, stageRecord: record}
}

func (n *runtimeOwner) checkOrderedLoad(batch *datav1alpha1.DataBatch) (bool, error) {
	control := n.state.Controls[batch.PipelineId]
	entry := n.state.OrderedReady[batch.PipelineId][batch.WindowSequence]
	if !control.GetInitialized() || control.Epoch != batch.Epoch || control.Generation != batch.Generation || control.Leadership != batch.Leadership || batch.WindowSequence <= control.WindowSequence {
		return false, nil // The batch became stale while awaiting the serial worker.
	}
	if batch.WindowSequence != control.WindowSequence+1 || entry.StageKey != stage.Key(batch, "transform") || !entry.matches(control) {
		return false, errors.New("load is not the next prepared sequence")
	}
	if !positionAtLeast(batch.Position, control.Position) {
		return false, errors.New("ordered load would rewind the source checkpoint")
	}
	return true, nil
}

func (n *runtimeOwner) runOrderedLoad(ctx context.Context, pipeline string, wake <-chan struct{}, load transport.Delivery) {
	const retryDelay = time.Second
	var published string
	for ctx.Err() == nil {
		result := n.submit(ctx, requestMessage{kind: "ordered-next", pipeline: pipeline, stageKey: published})
		err := result.err
		if err == nil && len(result.stageRecord.Jobs) > 0 {
			err = load(ctx, result.stageRecord.Jobs[0].Body)
			if err == nil {
				published = result.stageKey
				continue
			}
		}
		if err == nil {
			if result.stageKey != "" {
				// A publication receipt precedes control processing. Retry from
				// the load journal if the mirror has not advanced by the timeout.
				timer := time.NewTimer(30 * time.Second)
				select {
				case <-ctx.Done():
				case <-wake:
				case <-timer.C:
					published = ""
				}
				timer.Stop()
				continue
			}
			published = ""
			select {
			case <-ctx.Done():
			case <-wake:
			}
			continue
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("ordered load retrying", slog.String("pipeline_id", pipeline), slog.Any("error", err))
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (n *runtimeOwner) validateOrderedReady() error {
	for pipeline, entries := range n.state.OrderedReady {
		if !metav1.ValidID(pipeline) || len(entries) > orderedLoadLimit {
			return errors.New("invalid persisted ordered load window")
		}
		for seq, entry := range entries {
			if seq == 0 || entry.Generation == 0 || !metav1.ValidID(entry.Leadership) || !journal.ValidKey(entry.StageKey) {
				return errors.New("invalid persisted ordered load entry")
			}
			prefix := pipeline + "/" + strconv.FormatUint(entry.Epoch, 10) + "/" + strconv.FormatUint(entry.Generation, 10) + "/"
			batchID, matchesPrefix := strings.CutPrefix(entry.StageKey, prefix)
			batchID, matchesStage := strings.CutSuffix(batchID, "/transform")
			if !matchesPrefix || !matchesStage || !metav1.ValidID(batchID) {
				return errors.New("invalid persisted ordered load journal key")
			}
			if _, exists := n.state.Stages[entry.StageKey]; !exists {
				return errors.New("ordered load entry has no stage journal index")
			}
		}
	}
	return nil
}
