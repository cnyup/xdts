package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/go-mysql-org/go-mysql/mysql"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type catchupReceipt struct {
	ID     string                 `json:"id"`
	Epoch  uint64                 `json:"epoch"`
	GTID   string                 `json:"gtid"`
	Parked *corev1alpha1.Position `json:"parked,omitempty"`
}

func catchupReceiptPrefix(pipeline string, target atomicReceiptTarget) string {
	return fmt.Sprintf("engine/catchup-receipt/%x/", sha256.Sum256([]byte(pipeline+"\x00"+target.id+"\x00"+target.schema)))
}

// catchupTransactionGTID returns the true GTID of a whole binlog transaction
// carried by a full-sync batch. Its batch position is parked at the checkpoint
// that preceded the job. Older capture modes may aggregate transactions; leave
// their receipts untouched if the whole batch has no single transaction proof.
func catchupTransactionGTID(batch *datav1alpha1.DataBatch, source string) string {
	if batch.GetFullSyncId() == "" || batch.GetSnapshotGeneration() != 0 || len(batch.GetEvents()) == 0 {
		return ""
	}
	first := batch.Events[0]
	gtid, transaction := first.GetSourceGtid(), first.GetTransactionId()
	if gtid == "" || transaction != transactionIdentity(batch.PipelineId, source, gtid, "") {
		return ""
	}
	// MySQL GTID events supply one GTID, including any tag. Validate that the
	// signed rows have that shape before using them as deletion evidence.
	set, err := mysql.ParseMysqlGTIDSet(gtid)
	if err != nil {
		return ""
	}
	entries := set.(*mysql.MysqlGTIDSet)
	if len(*entries) != 1 {
		return ""
	}
	for _, tags := range *entries {
		if len(tags) != 1 {
			return ""
		}
		for _, intervals := range tags {
			if len(intervals) != 1 || intervals[0].Start <= 0 || intervals[0].Stop-intervals[0].Start != 1 {
				return ""
			}
		}
	}
	for _, row := range batch.Events[1:] {
		if row.GetSourceGtid() != gtid || row.GetTransactionId() != transaction {
			return ""
		}
	}
	return gtid
}

// CatchupReceiptPassed fences the same late batches as the collector. Catch-up
// COMMITs leave the checkpoint parked. Only a later checkpoint covering the
// transaction's own GTID proves the source can no longer need its receipt.
func CatchupReceiptPassed(checkpoint *runtimev1alpha1.PipelineControl, batch *datav1alpha1.DataBatch, order PositionOrder) bool {
	gtid := catchupTransactionGTID(batch, checkpoint.GetSourceId())
	return catchupReceiptPassed(checkpoint, batch.GetPosition(), gtid, order)
}

func catchupReceiptPassed(checkpoint *runtimev1alpha1.PipelineControl, parked *corev1alpha1.Position, gtid string, order PositionOrder) bool {
	if gtid == "" || order == nil || !checkpoint.GetInitialized() || checkpoint.GetPosition().GetGtid() == "" {
		return false
	}
	return (parked.IsZero() || AtomicReceiptPassed(checkpoint, "", parked, order)) && order(checkpoint.Position, &corev1alpha1.Position{Gtid: gtid})
}

func (e *Engine) retainCatchupReceipts(batch *datav1alpha1.DataBatch, groups []weightedGroup) error {
	pipeline := e.config.Pipeline
	if _, ok := e.retention.records.(store.KeyRangeLister); !ok || batch.Generation == 0 || batch.Epoch != pipeline.Parameters.PositionEpoch ||
		!metav1.ValidID(batch.Leadership) || !metav1.ValidID(batch.FullSyncId) || len(groups) != 1 {
		return nil
	}
	gtid := catchupTransactionGTID(batch, pipeline.SourceId)
	if gtid == "" {
		return nil
	}
	units, err := e.rowUnits(groups[0].identity, groups[0].rows)
	if err != nil {
		return err
	}
	var items []store.Item
	for _, unit := range units {
		if unit.ddl || !database.AtomicReceiptGCEnabled(unit.source) {
			continue
		}
		target := atomicReceiptTarget{id: unit.source.Id, schema: unit.source.Properties[database.AtomicReceiptSchemaProperty]}
		ref := catchupReceipt{ID: e.recordIdentity(unit.source, unit.batch), Epoch: batch.Epoch, GTID: gtid, Parked: batch.Position}
		key := fmt.Sprintf("%s%020d/%s", catchupReceiptPrefix(pipeline.Id, target), ref.Epoch, ref.ID)
		items = append(items, store.Item{Key: key, Value: ref})
	}
	if len(items) == 0 {
		return nil
	}
	// Keep one indexed document per receipt. Catch-up can load arbitrarily
	// many transactions while the normal retention index's checkpoint holds.
	return newDatabaseOperationError("catch-up receipt retention failed", e.retention.atomic.Apply(items))
}

func (e *Engine) collectCatchupReceipts(ctx context.Context, checkpoint *runtimev1alpha1.PipelineControl, targets map[atomicReceiptTarget]*corev1alpha1.DataSource) (bool, error) {
	var more bool
	var failures error
	for target, source := range targets {
		prefix := catchupReceiptPrefix(e.config.Pipeline.Id, target)
		page, items, next, err := e.retention.catchupReceiptPage(ctx, prefix, checkpoint)
		if err == nil && len(page) > 0 {
			if err = e.deleteAtomicReceipts(ctx, source, target.schema, page); err == nil {
				err = e.retention.atomic.Apply(items)
			}
		}
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		e.retention.advanceCatchupReceipts(prefix, next)
		more = more || next != "" && len(page) > 0
	}
	return more, failures
}

func (r *Retention) catchupReceiptPage(ctx context.Context, prefix string, checkpoint *runtimev1alpha1.PipelineControl) ([]atomicReceiptDeletion, []store.Item, string, error) {
	lister, ok := r.records.(store.KeyRangeLister)
	if !ok {
		return nil, nil, "", nil
	}
	r.lock.Lock()
	start := r.catchupScans[prefix]
	r.lock.Unlock()
	if start == "" {
		start = prefix + "-"
	}
	end := fmt.Sprintf("%s%020d0", prefix, checkpoint.GetEpoch())
	if checkpoint.GetPosition().GetGtid() == "" {
		end = fmt.Sprintf("%s%020d/-", prefix, checkpoint.GetEpoch())
	}
	if start >= end {
		start = prefix + "-"
	}
	keys, err := lister.KeysInRange(ctx, start, end, atomicReceiptGCPageSize)
	if err != nil {
		return nil, nil, "", err
	}
	var page []atomicReceiptDeletion
	var items []store.Item
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, nil, "", err
		}
		var ref catchupReceipt
		found, err := r.records.Load(key, &ref)
		if err != nil {
			return nil, nil, "", err
		}
		if !found {
			continue
		}
		if !metav1.ValidID(ref.ID) || key != fmt.Sprintf("%s%020d/%s", prefix, ref.Epoch, ref.ID) || ref.Epoch > checkpoint.GetEpoch() || ref.GTID == "" {
			return nil, nil, "", errors.New("invalid retained catch-up receipt")
		}
		if ref.Epoch == checkpoint.GetEpoch() && !catchupReceiptPassed(checkpoint, ref.Parked, ref.GTID, r.order) {
			continue
		}
		page = append(page, atomicReceiptDeletion{ref: atomicReceiptRef{ID: ref.ID}})
		items = append(items, store.Item{Key: key, Delete: true})
		items = append(items, batchManifest{Rows: []string{ref.ID}}.deletions(checkpoint.GetPipelineId())...)
	}
	var next string
	if len(keys) == atomicReceiptGCPageSize {
		// IDs have a fixed length. Append a byte to seek past the last key,
		// including when it stays retained because its GTID has not passed.
		next = keys[len(keys)-1] + "-"
	}
	return page, items, next, nil
}

func (r *Retention) advanceCatchupReceipts(prefix, next string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if next == "" {
		delete(r.catchupScans, prefix)
		return
	}
	if r.catchupScans == nil {
		r.catchupScans = make(map[string]string)
	}
	r.catchupScans[prefix] = next
}
