package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// The target and schema bind each key to the same destination used for Load.
// A fixed-size hash keeps the scoped SQLite key within its length limit.
func commandReceiptPrefix(pipeline string, target atomicReceiptTarget) string {
	return fmt.Sprintf("engine/command-receipt/%x", sha256.Sum256([]byte(pipeline+"\x00"+target.id+"\x00"+target.schema)))
}

func commandReceiptFence(prefix string, epoch, generation uint64) string {
	return fmt.Sprintf("%s/%020d/%020d", prefix, epoch, generation)
}

func (e *Engine) retainAtomicCommandReceipts(batch *datav1alpha1.DataBatch, groups []weightedGroup) error {
	generation := batch.Generation
	if batch.SnapshotGeneration > generation {
		return errors.New("snapshot receipt generation exceeds the active generation")
	}
	if batch.SnapshotGeneration != 0 {
		generation = batch.SnapshotGeneration
	}
	if _, ok := e.retention.records.(store.KeyRangeLister); !ok || batch.Generation == 0 ||
		batch.Epoch != e.config.Pipeline.Parameters.PositionEpoch || !metav1.ValidID(batch.Leadership) ||
		!metav1.ValidID(batch.Id) || !metav1.ValidID(batch.FullSyncId) {
		return nil
	}
	var items []store.Item
	for _, group := range groups {
		// Binlog replay can share receipts with normal incremental loading.
		// Only receipts owned by this command belong in its index.
		if group.identity != batch.Id || slices.ContainsFunc(group.rows, func(row *datav1alpha1.RowEvent) bool { return row.TransactionId != "" }) {
			continue
		}
		units, err := e.rowUnits(group.identity, group.rows)
		if err != nil {
			return err
		}
		for _, unit := range units {
			if unit.ddl || !database.AtomicCommandReceiptGCEnabled(unit.source) {
				continue
			}
			target := atomicReceiptTarget{id: unit.source.Id, schema: unit.source.Properties[database.AtomicReceiptSchemaProperty]}
			prefix := commandReceiptPrefix(e.config.Pipeline.Id, target)
			key := commandReceiptFence(prefix, batch.Epoch, generation) + "/" + batch.FullSyncId + "/" + batch.Id
			items = append(items, store.Item{Key: key})
		}
	}
	if len(items) == 0 {
		return nil
	}
	return newDatabaseOperationError("command receipt retention failed", e.retention.atomic.Apply(items))
}

// CollectAtomicCommandReceipts uses durable source fences instead of the
// incremental position, which stays fixed while a command emits batches.
// The serial Load worker calls it under the same gate it uses for DML.
func (e *Engine) CollectAtomicCommandReceipts(ctx context.Context, checkpoint, completed *runtimev1alpha1.PipelineControl) (more bool, err error) {
	pipeline := e.config.Pipeline
	if e.retention == nil || !checkpoint.GetInitialized() || checkpoint.GetGeneration() == 0 ||
		checkpoint.GetPipelineId() != pipeline.Id || checkpoint.GetSourceId() != pipeline.SourceId ||
		checkpoint.GetEpoch() != pipeline.Parameters.PositionEpoch || !metav1.ValidID(checkpoint.GetLeadership()) {
		return false, nil
	}
	lister, ok := e.retention.records.(store.KeyRangeLister)
	if !ok {
		return false, nil
	}
	remaining := atomicReceiptGCPageSize
	seen := make(map[atomicReceiptTarget]bool)
	for _, pair := range e.config.Pairs {
		source := pair.Target
		target := atomicReceiptTarget{id: source.Id, schema: source.Properties[database.AtomicReceiptSchemaProperty]}
		if seen[target] || !database.AtomicCommandReceiptGCEnabled(source) {
			continue
		}
		seen[target] = true
		prefix := commandReceiptPrefix(pipeline.Id, target)
		keys, err := commandReceiptPage(ctx, lister, prefix, checkpoint, completed, remaining)
		if err != nil {
			return false, err
		}
		if len(keys) == 0 {
			continue
		}
		page, items, err := commandReceiptDeletions(pipeline.Id, source, prefix, keys)
		if err != nil {
			return false, err
		}
		if err := e.deleteAtomicReceipts(ctx, source, target.schema, page); err != nil {
			return false, err
		}
		// Repeating the exact MySQL DELETE after losing its response is safe.
		// Keep the local keys until MySQL has acknowledged deletion.
		if err := e.retention.atomic.Apply(items); err != nil {
			return false, err
		}
		remaining -= len(page)
		if remaining == 0 {
			return true, nil
		}
	}
	return false, nil
}

func commandReceiptPage(ctx context.Context, lister store.KeyRangeLister, prefix string, checkpoint, completed *runtimev1alpha1.PipelineControl, limit int) ([]string, error) {
	generation := checkpoint.Generation
	if checkpoint.SnapshotGeneration > generation {
		return nil, errors.New("snapshot receipt fence exceeds the active generation")
	}
	if checkpoint.SnapshotGeneration != 0 {
		generation = checkpoint.SnapshotGeneration
	}
	fence := commandReceiptFence(prefix, checkpoint.Epoch, generation)
	// The first generation of a resumable snapshot pins its receipts until
	// the job completes or a claim for different work supersedes it.
	keys, err := lister.KeysInRange(ctx, prefix+"/0", fence, limit)
	if err != nil || len(keys) == limit {
		return keys, err
	}
	if completed.GetPipelineId() != checkpoint.PipelineId || completed.GetSourceId() != checkpoint.SourceId ||
		completed.GetEpoch() != checkpoint.Epoch || completed.GetGeneration() != checkpoint.Generation ||
		completed.GetLeadership() != checkpoint.Leadership || completed.GetSnapshotGeneration() != checkpoint.SnapshotGeneration ||
		!metav1.ValidID(completed.GetCorrelationId()) {
		return keys, nil
	}
	command := fence + "/" + completed.CorrelationId
	// '/' sorts immediately before '0'. Include children of this exact
	// command without matching another command that shares its name prefix.
	confirmed, err := lister.KeysInRange(ctx, command+"/-", command+"0", limit-len(keys))
	return append(keys, confirmed...), err
}

func commandReceiptDeletions(pipeline string, source *corev1alpha1.DataSource, prefix string, keys []string) ([]atomicReceiptDeletion, []store.Item, error) {
	page := make([]atomicReceiptDeletion, 0, len(keys))
	items := make([]store.Item, 0, 3*len(keys))
	for _, key := range keys {
		path, scoped := strings.CutPrefix(key, prefix+"/")
		parts := strings.Split(path, "/")
		if !scoped || len(parts) != 4 || !metav1.ValidID(parts[3]) {
			return nil, nil, errors.New("invalid retained command receipt key")
		}
		epoch, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			return nil, nil, errors.New("invalid retained command receipt epoch")
		}
		id := sqlReceiptIdentity(source, epoch, parts[3])
		page = append(page, atomicReceiptDeletion{ref: atomicReceiptRef{ID: id}})
		items = append(items, store.Item{Key: key, Delete: true},
			store.Item{Key: engineRecordKey("receipt", pipeline, id), Delete: true},
			store.Item{Key: engineRecordKey("intent", pipeline, id), Delete: true})
	}
	return page, items, nil
}
