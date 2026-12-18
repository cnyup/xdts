package engine

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const atomicReceiptGCPageSize = 256

type atomicReceiptRef struct {
	TargetID string `json:"target_id"`
	Schema   string `json:"schema"`
	ID       string `json:"id"`
}

type atomicReceiptTarget struct {
	id, schema string
}

func (ref atomicReceiptRef) target() atomicReceiptTarget {
	return atomicReceiptTarget{id: ref.TargetID, schema: ref.Schema}
}

type atomicReceiptDeletion struct {
	manifest string
	ref      atomicReceiptRef
}

// AtomicReceiptPassed compares a batch with an authenticated checkpoint from
// the same epoch. At an equal or unknown position only the exact committed
// batch is covered. A file position can be compared with a GTID checkpoint
// when both also carry file offsets.
func AtomicReceiptPassed(checkpoint *runtimev1alpha1.PipelineControl, batchID string, position *corev1alpha1.Position, order PositionOrder) bool {
	if !checkpoint.GetInitialized() {
		return false
	}
	if batchID != "" && checkpoint.GetBatchId() == batchID {
		return true
	}
	if order == nil {
		return false
	}
	next, prior := checkpoint.GetPosition(), position
	if next.GetGtid() == "" || prior.GetGtid() == "" {
		if next.GetFile() == "" || prior.GetFile() == "" || next.GetOffset() == 0 || prior.GetOffset() == 0 {
			return false
		}
		next = &corev1alpha1.Position{File: next.File, Offset: next.Offset}
		prior = &corev1alpha1.Position{File: prior.File, Offset: prior.Offset}
	}
	return order(next, prior) && !order(prior, next)
}

// CollectAtomicReceipts reclaims confirmed receipts under the serial Load
// worker's fence. It requires the current durable checkpoint and must not run
// concurrently with admitting or executing a batch on the same pipeline.
func (e *Engine) CollectAtomicReceipts(ctx context.Context, checkpoint *runtimev1alpha1.PipelineControl) (more bool, err error) {
	pipeline := e.config.Pipeline
	epoch := pipeline.Parameters.PositionEpoch
	if e.retention == nil || !checkpoint.GetInitialized() || checkpoint.GetGeneration() == 0 ||
		checkpoint.GetPipelineId() != pipeline.Id || checkpoint.GetSourceId() != pipeline.SourceId || checkpoint.GetEpoch() != epoch {
		return false, nil
	}
	targets := make(map[atomicReceiptTarget]*corev1alpha1.DataSource)
	for _, pair := range e.config.Pairs {
		if database.AtomicReceiptGCEnabled(pair.Target) {
			key := atomicReceiptTarget{id: pair.Target.Id, schema: pair.Target.Properties[database.AtomicReceiptSchemaProperty]}
			targets[key] = pair.Target
		}
	}
	if len(targets) == 0 {
		return false, nil
	}
	pages, err := e.retention.atomicReceiptPage(ctx, pipeline.Id, epoch, checkpoint, targets)
	if err != nil {
		return false, err
	}
	var failures error
	confirmed := 0
	for target, page := range pages {
		if err := ctx.Err(); err != nil {
			return false, errors.Join(failures, err)
		}
		if err := e.deleteAtomicReceipts(ctx, targets[target], target.schema, page); err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		if err := e.retention.forgetAtomicReceipts(pipeline.Id, page); err != nil {
			return false, errors.Join(failures, err)
		}
		confirmed += len(page)
	}
	more, err = e.collectCatchupReceipts(ctx, checkpoint, targets)
	return confirmed == atomicReceiptGCPageSize || more, errors.Join(failures, err)
}

// atomicReceiptPage loads a bounded set of keys and releases the local lock
// before the collector talks to MySQL. A table name obtained from another
// configuration can be used only while the active target still matches it.
func (r *Retention) atomicReceiptPage(ctx context.Context, pipeline string, epoch uint64, checkpoint *runtimev1alpha1.PipelineControl, targets map[atomicReceiptTarget]*corev1alpha1.DataSource) (map[atomicReceiptTarget][]atomicReceiptDeletion, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	var index retentionIndex
	if _, err := r.records.Load(engineRecordKey(retentionKind, pipeline, retentionIndexName), &index); err != nil {
		return nil, err
	}
	pages := make(map[atomicReceiptTarget][]atomicReceiptDeletion)
	selected := 0
	for _, batch := range index.Batches {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if batch.Epoch > epoch || batch.Epoch == epoch && (checkpoint.GetEpoch() != epoch || !AtomicReceiptPassed(checkpoint, batch.ID, batch.position(), r.order)) {
			continue
		}
		name := batch.manifestName()
		var manifest batchManifest
		if _, err := r.records.Load(engineRecordKey(manifestKind, pipeline, name), &manifest); err != nil {
			return nil, err
		}
		for _, ref := range manifest.Atomic {
			target := ref.target()
			if targets[target] == nil {
				continue
			}
			pages[target] = append(pages[target], atomicReceiptDeletion{manifest: name, ref: ref})
			selected++
			if selected == atomicReceiptGCPageSize {
				return pages, nil
			}
		}
	}
	return pages, nil
}

func (e *Engine) deleteAtomicReceipts(ctx context.Context, target *corev1alpha1.DataSource, schema string, page []atomicReceiptDeletion) error {
	table, err := qualifiedTableName(schema, loadReceiptTable)
	if err != nil {
		return err
	}
	db, err := e.databases.Open(target)
	if err != nil {
		return err
	}
	args := make([]any, 0, len(page)+1)
	args = append(args, e.config.Pipeline.Id)
	for _, item := range page {
		args = append(args, item.ref.ID)
	}
	query := "DELETE FROM " + table + " WHERE pipeline_id=? AND receipt_id IN (?" + strings.Repeat(",?", len(page)-1) + ") LIMIT " + strconv.Itoa(len(page))
	_, err = db.ExecContext(ctx, query, args...)
	return newDatabaseOperationError("atomic receipt deletion failed", err)
}

// forgetAtomicReceipts updates the index only after a successful MySQL DELETE.
// If the process stops before this update, repeating DELETE is safe.
func (r *Retention) forgetAtomicReceipts(pipeline string, page []atomicReceiptDeletion) error {
	r.lock.Lock()
	defer r.lock.Unlock()
	indexKey := engineRecordKey(retentionKind, pipeline, retentionIndexName)
	var index retentionIndex
	if _, err := r.records.Load(indexKey, &index); err != nil {
		return err
	}
	confirmed := make(map[string]map[atomicReceiptRef]bool)
	for _, item := range page {
		if confirmed[item.manifest] == nil {
			confirmed[item.manifest] = make(map[atomicReceiptRef]bool)
		}
		confirmed[item.manifest][item.ref] = true
	}
	var items []store.Item
	removed := make(map[string]bool)
	for name, refs := range confirmed {
		key := engineRecordKey(manifestKind, pipeline, name)
		var manifest batchManifest
		found, err := r.records.Load(key, &manifest)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		cleared := make(map[string]bool, len(refs))
		manifest.Atomic = slices.DeleteFunc(manifest.Atomic, func(ref atomicReceiptRef) bool {
			if !refs[ref] {
				return false
			}
			cleared[ref.ID] = true
			return true
		})
		// The same checkpoint proves these row identities have passed. Retire
		// legacy fallback records too, even if this was an idle collector pass.
		var retired batchManifest
		manifest.Rows = slices.DeleteFunc(manifest.Rows, func(id string) bool {
			if !cleared[id] {
				return false
			}
			retired.Rows = append(retired.Rows, id)
			return true
		})
		items = append(items, retired.deletions(pipeline)...)
		empty := len(manifest.Atomic)+len(manifest.Rows)+len(manifest.DDL) == 0
		items = append(items, store.Item{Key: key, Value: manifest, Delete: empty})
		if empty {
			removed[name] = true
		}
	}
	if len(removed) > 0 {
		index.Batches = slices.DeleteFunc(index.Batches, func(batch retainedBatch) bool { return removed[batch.manifestName()] })
		items = append(items, store.Item{Key: indexKey, Value: index, Delete: len(index.Batches) == 0})
	}
	return r.atomic.Apply(items)
}
