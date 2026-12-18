package node

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/fileinventory"
	workermodel "xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

var errCheckpointRewind = errors.New("selector claim would rewind checkpoint")

// This optional capability is implemented by transport leases. It keeps a durable
// checkpoint available even when a replacement node has never been online.
type checkpointLease interface {
	transport.Lease
	Recover(context.Context, string) ([][]byte, error)
	Compact(context.Context, string, []byte) error
}

type checkpointRecord struct {
	envelope *runtimev1alpha1.Envelope
	control  *runtimev1alpha1.PipelineControl
	body     []byte
}

func (n *runtimeOwner) recoverCheckpoint(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher checkpointLease) (uint64, error) {
	bodies, err := publisher.Recover(ctx, pc.Pipeline.Id)
	if err != nil {
		return 0, err
	}
	// The owner folds the authenticated history before touching live state. A
	// historical starting CLAIM may be below a later locally committed offset.
	// Applying it as a live claim would poison every attempt to recover its tail.
	result := n.submit(ctx, requestMessage{kind: "checkpoint-recover", pipeline: pc.Pipeline.Id, revision: revision, checkpointBodies: bodies})
	return result.generationFloor, result.err
}

func (n *runtimeOwner) compactCheckpoint(ctx context.Context, pc *runtimev1alpha1.PipelineConfig, revision uint64, publisher checkpointLease, claim *runtimev1alpha1.PipelineControl) error {
	latest := n.awaitControlBarrier(ctx, pc, revision, publisher, true)
	if latest.err != nil {
		return latest.err
	}
	var bodies [][]byte
	var err error
	if maintenance, ok := publisher.(transport.CheckpointMaintenance); ok {
		bodies, err = maintenance.RecoverThrough(ctx, pc.Pipeline.Id, latest.checkpointMarker)
	} else {
		bodies, err = publisher.Recover(ctx, pc.Pipeline.Id)
	}
	if err != nil {
		return err
	}
	// The marker belongs to the recovered prefix. Later arrivals remain outside
	// its ACK boundary, even when the owner has already seen their live mirror.
	latest = n.submit(ctx, requestMessage{kind: "checkpoint-recover", pipeline: pc.Pipeline.Id, revision: revision, checkpointBodies: bodies})
	if latest.err != nil {
		return latest.err
	}
	if latest.control.Generation != claim.Generation || latest.control.Leadership != claim.Leadership {
		return errors.New("selector checkpoint ownership changed")
	}
	// A lone COMMIT cannot bootstrap a new node: persist a complete signed STATE.
	state := iproto.CloneMessage(latest.control)
	state.FileChanges = nil
	state.Id = metav1.NewID()
	state.Kind = "STATE"
	state.Initialized = true
	job, err := n.encoder.Build(runtimev1alpha1.KindControl, pc.Pipeline.Id, revision, state, "", pc.Token, "")
	if err != nil {
		return err
	}
	return publisher.Compact(ctx, pc.Pipeline.Id, job.Body)
}

// checkpointGeneration is an authenticated history partition. COMMIT records
// only extend a complete baseline with the same fencing identity.
type checkpointGeneration struct {
	leadership string
	baselines  []checkpointRecord
	commits    []checkpointRecord
}

func (n *runtimeOwner) validateCheckpointRecord(record checkpointRecord, pc *runtimev1alpha1.PipelineConfig) error {
	c, envelope := iproto.CloneMessage(record.control), iproto.CloneMessage(record.envelope)
	if !metav1.ValidID(c.Id) || c.Generation == 0 || !metav1.ValidID(c.Leadership) || c.SourceId != workermodel.SourceID(pc) {
		return errors.New("invalid retained checkpoint fencing identity")
	}
	authority, exists := n.pipeline(c.PipelineId, envelope.Revision)
	if !exists || c.SourceId != workermodel.SourceID(authority) {
		return errors.New("unknown retained checkpoint configuration")
	}
	if c.WindowSequence != 0 && (!authority.TargetOrdered || c.Kind == "CLAIM" || !metav1.ValidID(c.BatchId)) {
		return errors.New("invalid retained ordered checkpoint")
	}
	if c.SnapshotGeneration > c.Generation || c.Kind == "COMMIT" && c.SnapshotGeneration != 0 {
		return errors.New("invalid retained snapshot receipt generation")
	}
	assigned := authority.Pipeline.SelectNodes
	if c.Kind == "COMMIT" {
		assigned = authority.Pipeline.LoadNodes
		if !metav1.ValidID(c.BatchId) {
			return errors.New("invalid retained committed batch identity")
		}
	} else if !c.Initialized {
		return errors.New("invalid retained complete checkpoint")
	}
	if !slices.Contains(assigned, envelope.NodeId) {
		return errors.New("retained checkpoint sender is not assigned")
	}
	if !positionAtLeast(c.Position, c.Position) {
		return errors.New("invalid retained checkpoint position")
	}
	if err := fileinventory.Validate(c.FileInventory, false); err != nil {
		return err
	}
	if err := fileinventory.Validate(c.FileChanges, true); err != nil {
		return err
	}
	if (len(c.FileInventory) > 0 || len(c.FileChanges) > 0) && !strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "FILE") {
		return errors.New("file inventory requires a file selector")
	}
	if c.Kind == "COMMIT" && len(c.FileInventory) > 0 || c.Kind != "COMMIT" && len(c.FileChanges) > 0 {
		return errors.New("invalid retained file inventory kind")
	}
	for key := range c.FileChanges {
		pair, _, _ := strings.Cut(key, "/")
		if !slices.ContainsFunc(authority.Pairs, func(p *runtimev1alpha1.PairConfig) bool { return p.Pair.Id == pair }) {
			return errors.New("retained file inventory mapping is not assigned")
		}
	}
	return nil
}

// restoreCheckpoint runs only in the owner loop. It validates the entire
// history before any mutation, folds complete snapshots plus fenced deltas,
// and keeps a newer local checkpoint even if a later claim started behind it.
// The returned generation floor is separate from that checkpoint's ownership.
func (n *runtimeOwner) restoreCheckpoint(request requestMessage) responseMessage {
	pc, exists := n.pipeline(request.pipeline, 0)
	if !exists || !n.acceptsRevision(request.pipeline, request.revision) {
		return responseMessage{err: errors.New("checkpoint configuration was superseded")}
	}
	records, stale, err := checkpointRecords(request.checkpointBodies, pc, n.state.Config.Revision)
	if err != nil {
		return responseMessage{err: err}
	}
	if stale > 0 {
		slog.Warn("ignored retained checkpoint records from another pipeline incarnation",
			slog.String("pipeline_id", pc.Pipeline.Id), slog.Int("records", stale))
	}
	current := fileinventory.CopyControl(n.state.Controls[request.pipeline])
	if current.Initialized && (current.Epoch != pc.Pipeline.Parameters.PositionEpoch || current.SourceId != workermodel.SourceID(pc)) {
		return responseMessage{err: errors.New("local checkpoint identity differs from configuration")}
	}
	activePairs := make(map[string]bool, len(pc.Pairs))
	for _, pair := range pc.Pairs {
		activePairs[pair.Pair.Id] = true
	}
	// A new CLAIM intentionally removes inventory of mappings deleted from the
	// current configuration. Compare checkpoints in that same active mapping
	// domain, after authenticating each historical record with its own revision.
	current.FileInventory = checkpointFileInventory(current.FileInventory, activePairs)
	best := iproto.CloneMessage(current)
	bestSender := n.config.GetId()
	floor := current.Generation
	groups := make(map[uint64]*checkpointGeneration)
	for _, record := range records {
		if err := n.validateCheckpointRecord(record, pc); err != nil {
			return responseMessage{err: err}
		}
		record.control.FileInventory = checkpointFileInventory(record.control.FileInventory, activePairs)
		record.control.FileChanges = checkpointFileInventory(record.control.FileChanges, activePairs)
		c := iproto.CloneMessage(record.control)
		floor = max(floor, c.Generation)
		group := groups[c.Generation]
		if group == nil {
			group = &checkpointGeneration{leadership: c.Leadership}
			groups[c.Generation] = group
		}
		if group.leadership != c.Leadership || current.Initialized && c.Generation == current.Generation && c.Leadership != current.Leadership {
			return responseMessage{err: errors.New("conflicting retained checkpoint leadership")}
		}
		if c.Kind == "COMMIT" {
			group.commits = append(group.commits, record)
		} else {
			group.baselines = append(group.baselines, record)
		}
	}
	for generation, group := range groups {
		base := &runtimev1alpha1.PipelineControl{}
		sender := ""
		if current.Initialized && generation == current.Generation && group.leadership == current.Leadership {
			base, sender = fileinventory.CopyControl(current), n.config.GetId()
		}
		for _, record := range group.baselines {
			c := iproto.CloneMessage(record.control)
			if !base.Initialized {
				base, sender = fileinventory.CopyControl(c), record.envelope.NodeId
				continue
			}
			if c.SnapshotGeneration != base.SnapshotGeneration {
				return responseMessage{err: errors.New("conflicting retained snapshot receipt generation")}
			}
			order, err := compareCheckpointProgress(c, base)
			if err != nil {
				return responseMessage{err: err}
			}
			if order == 0 && !maps.Equal(c.FileInventory, base.FileInventory) {
				return responseMessage{err: errors.New("conflicting retained file inventory snapshot")}
			}
			if order > 0 {
				base, sender = fileinventory.CopyControl(c), record.envelope.NodeId
			}
		}
		if !base.Initialized {
			continue // A COMMIT alone cannot establish a new fencing identity.
		}
		var positionErr error
		sort.SliceStable(group.commits, func(i, j int) bool {
			order, err := compareCheckpointProgress(group.commits[i].control, group.commits[j].control)
			if err != nil {
				positionErr = err
			}
			return order < 0
		})
		if positionErr != nil {
			return responseMessage{err: positionErr}
		}
		for _, record := range group.commits {
			c := iproto.CloneMessage(record.control)
			order, err := compareCheckpointProgress(c, base)
			if err != nil {
				return responseMessage{err: err}
			}
			if order <= 0 {
				continue
			}
			if c.WindowSequence != 0 && c.WindowSequence-base.WindowSequence != 1 {
				return responseMessage{err: errors.New("retained ordered commit has an uncommitted predecessor")}
			}
			base, err = fileinventory.Apply(base, c.FileChanges)
			if err != nil {
				return responseMessage{err: err}
			}
			base.Position, base.BatchId = iproto.CloneMessage(c.Position), c.BatchId
			base.WindowSequence = c.WindowSequence
		}
		if !best.Initialized {
			best, bestSender = iproto.CloneMessage(base), sender
			continue
		}
		order, err := compareCheckpointProgress(base, best)
		if err != nil {
			return responseMessage{err: err}
		}
		if order == 0 && !maps.Equal(base.FileInventory, best.FileInventory) {
			return responseMessage{err: errors.New("conflicting retained file inventory checkpoint")}
		}
		if order > 0 || order == 0 && base.Generation > best.Generation {
			best, bestSender = iproto.CloneMessage(base), sender
		}
	}
	if !best.Initialized {
		if len(records) != 0 {
			return responseMessage{err: errors.New("retained checkpoint has no complete baseline")}
		}
		return responseMessage{generationFloor: floor}
	}
	if strings.EqualFold(pc.Pipeline.Parameters.SelectorMode, "FILE") {
		for generation, group := range groups {
			if len(group.baselines) != 0 || current.Initialized && generation == current.Generation && group.leadership == current.Leadership {
				continue
			}
			for _, record := range group.commits {
				if len(record.control.FileChanges) > 0 && !positionAtLeast(best.Position, record.control.Position) {
					return responseMessage{err: errors.New("retained file commit has no complete inventory baseline")}
				}
			}
		}
	}
	// A complete older generation may prove a later committed position, but
	// recovery must never make its old leadership live again. Keep the local
	// fencing identity until the lease holder publishes a fresh greater claim.
	if current.Initialized && best.Generation < current.Generation {
		if current.WindowSequence != 0 {
			return responseMessage{err: errors.New("retained checkpoint from an older generation exceeds ordered progress")}
		}
		best.Generation, best.Leadership = current.Generation, current.Leadership
		best.WindowSequence = current.WindowSequence
		best.SnapshotGeneration = current.SnapshotGeneration
		best.Id, best.Kind, bestSender = current.Id, current.Kind, n.config.GetId()
	}
	// No source read starts until the selected full checkpoint and window
	// reconciliation are durable. Waiter replies happen after that same save.
	waits := make(map[string]error)
	foreign := best.Generation > current.Generation && bestSender != n.config.GetId()
	entries := n.state.Windows[request.pipeline]
	confirmedIndex := slices.IndexFunc(entries, func(entry PendingWindowBatch) bool {
		return entry.Batch.Id == best.BatchId && entry.Batch.Epoch == best.Epoch && entry.Batch.FullSyncId == ""
	})
	for index, entry := range entries {
		if foreign {
			waits[entry.Batch.Id] = errors.New("selector ownership transferred")
		} else if entry.Batch.FullSyncId == "" && entry.Batch.Epoch == best.Epoch && (index <= confirmedIndex || checkpointCoversBatch(best, entry.Batch)) {
			waits[entry.Batch.Id] = nil
		}
	}
	if pending, exists := n.state.Pending[request.pipeline]; exists {
		if foreign {
			waits[pending.Id] = errors.New("selector ownership transferred")
		} else if checkpointCoversBatch(best, pending) {
			waits[pending.Id] = nil
		}
	}
	best.FileChanges = nil
	// Full-sync COMMITs deliberately retain one incremental position until the
	// final barrier. After validating the entire history, an unchanged, already
	// durable control needs no rewrite of that pipeline's large pending batch.
	// Reconciliation and any authority change still pass through save below.
	if pruned := n.reconcileOrderedReady(best); !pruned && !foreign && len(waits) == 0 && len(n.state.Windows[request.pipeline]) == 0 &&
		proto.Equal(n.state.Controls[request.pipeline], best) && proto.Equal(n.state.Positions[request.pipeline], best.Position) &&
		proto.Equal(n.persisted.Controls[request.pipeline], current) && proto.Equal(n.persisted.Positions[request.pipeline], best.Position) {
		return responseMessage{control: fileinventory.CopyControl(best), generationFloor: floor}
	}
	if foreign {
		delete(n.state.Windows, request.pipeline)
		delete(n.state.Pending, request.pipeline)
	} else {
		entries := n.state.Windows[request.pipeline]
		for len(entries) > 0 {
			if _, remove := waits[entries[0].Batch.Id]; !remove {
				break
			}
			entries = entries[1:]
		}
		if len(entries) == 0 {
			delete(n.state.Windows, request.pipeline)
		} else {
			n.state.Windows[request.pipeline] = entries
		}
		if pending, exists := n.state.Pending[request.pipeline]; exists {
			if _, remove := waits[pending.Id]; remove {
				delete(n.state.Pending, request.pipeline)
			}
		}
		if len(entries) > 0 {
			n.state.Pending[request.pipeline] = entries[0].Batch
		}
	}
	for id, job := range n.state.Outbox {
		_, completed := waits[job.BatchID]
		if !foreign && !completed {
			continue
		}
		envelope, err := runtimev1alpha1.DecodeEnvelope(job.Body)
		if err == nil && envelope.Kind == runtimev1alpha1.KindData && envelope.PipelineId == request.pipeline {
			delete(n.state.Outbox, id)
			delete(n.publishedAt, id)
		}
	}
	n.state.Controls[request.pipeline] = fileinventory.CopyControl(best)
	n.state.Positions[request.pipeline] = iproto.CloneMessage(best.Position)
	if err := n.save(); err != nil {
		return responseMessage{err: err}
	}
	for id, err := range waits {
		if waiting := n.waits[id]; waiting != nil {
			delete(n.waits, id)
			select {
			case waiting <- responseMessage{err: err}:
			default:
			}
		}
	}
	return responseMessage{control: fileinventory.CopyControl(best), generationFloor: floor}
}

// checkpointCoversBatch requires batch-level proof at an equal position. Empty
// initial/rotate batches can share a GTID with the last committed batch; that
// does not prove they reached Load. A strictly newer position covers its prefix.
func checkpointCoversBatch(control *runtimev1alpha1.PipelineControl, batch *datav1alpha1.DataBatch) bool {
	if batch.WindowSequence != 0 && batch.Generation == control.Generation && batch.Leadership == control.Leadership {
		return batch.FullSyncId == "" && batch.Epoch == control.Epoch &&
			(batch.WindowSequence < control.WindowSequence || batch.WindowSequence == control.WindowSequence && control.BatchId == batch.Id)
	}
	return batch.FullSyncId == "" && batch.Epoch == control.Epoch &&
		(control.BatchId == batch.Id || positionAtLeast(control.Position, batch.Position) && !positionAtLeast(batch.Position, control.Position))
}

// checkpointRecords authenticates retained history with the pipeline token.
// A record that is well formed but signed with another token belongs to an
// earlier incarnation of the same pipeline ID (deleted and recreated, which
// issues a new token). It is never applied; it is only counted so the caller
// can report it, and the next Compact acknowledges it away.
func checkpointRecords(bodies [][]byte, pc *runtimev1alpha1.PipelineConfig, revision uint64) (records []checkpointRecord, stale int, err error) {
	records = make([]checkpointRecord, 0, len(bodies))
	for _, body := range bodies {
		envelope, err := runtimev1alpha1.DecodeEnvelope(body)
		if err != nil {
			return nil, 0, err
		}
		if envelope.Kind != runtimev1alpha1.KindControl || envelope.PipelineId != pc.Pipeline.Id {
			return nil, 0, errors.New("invalid retained pipeline control authentication")
		}
		if !envelope.Verify(pc.Token) {
			stale++
			continue
		}
		var c = &runtimev1alpha1.PipelineControl{}
		if err = envelope.DecodePayload(c); err != nil {
			return nil, 0, err
		}
		if c.PipelineId != pc.Pipeline.Id {
			return nil, 0, errors.New("invalid retained pipeline control identity")
		}
		if c.Epoch != pc.Pipeline.Parameters.PositionEpoch {
			continue
		}
		if envelope.Revision > revision {
			return nil, 0, errors.New("retained checkpoint requires newer pipeline configuration")
		}
		if c.Kind != "CLAIM" && c.Kind != "COMMIT" && c.Kind != "STATE" {
			continue
		}
		records = append(records, checkpointRecord{envelope: envelope, control: c, body: append([]byte(nil), body...)})
	}
	sort.SliceStable(records, func(i, j int) bool {
		a, b := iproto.CloneMessage(records[i].control), iproto.CloneMessage(records[j].control)
		if a.Generation != b.Generation {
			return a.Generation < b.Generation
		}
		if a.Kind != b.Kind && (a.Kind == "CLAIM" || b.Kind == "CLAIM") {
			return a.Kind == "CLAIM"
		}
		if !a.Position.Equal(b.Position) {
			ab, ba := positionAtLeast(a.Position, b.Position), positionAtLeast(b.Position, a.Position)
			if ab != ba {
				return ba
			}
		}
		return records[i].envelope.Id < records[j].envelope.Id
	})
	return records, stale, nil
}

func compareCheckpointProgress(a, b *runtimev1alpha1.PipelineControl) (int, error) {
	order, err := compareCheckpointPositions(a.Position, b.Position)
	if err != nil || a.Generation != b.Generation || a.Leadership != b.Leadership {
		return order, err
	}
	if a.WindowSequence == b.WindowSequence {
		if a.WindowSequence != 0 && (order != 0 || a.BatchId != b.BatchId || !a.Position.Equal(b.Position)) {
			return 0, errors.New("conflicting retained ordered checkpoint sequence")
		}
		return order, nil
	}
	if a.WindowSequence > b.WindowSequence && order >= 0 {
		return 1, nil
	}
	if a.WindowSequence < b.WindowSequence && order <= 0 {
		return -1, nil
	}
	return 0, errors.New("ordered checkpoint sequence conflicts with the binlog position")
}

func compareCheckpointPositions(a, b *corev1alpha1.Position) (int, error) {
	ab, ba := positionAtLeast(a, b), positionAtLeast(b, a)
	switch {
	case ab && ba:
		return 0, nil
	case ab:
		return 1, nil
	case ba:
		return -1, nil
	default:
		return 0, errors.New("retained checkpoint positions are incomparable")
	}
}

func checkpointFileInventory(values map[string]string, activePairs map[string]bool) map[string]string {
	if values == nil {
		return nil
	}
	filtered := make(map[string]string, len(values))
	for key, checksum := range values {
		pair, _, _ := strings.Cut(key, "/")
		if activePairs[pair] {
			filtered[key] = checksum
		}
	}
	return filtered
}
