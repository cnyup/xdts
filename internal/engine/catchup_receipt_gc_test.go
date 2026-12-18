package engine

import (
	"fmt"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"xdts.io/mysql/internal/engine/database"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const catchupSourceSID = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"

func catchupTestOrder(next, prior *corev1alpha1.Position) bool {
	got, err := mysql.ParseMysqlGTIDSet(next.GetGtid())
	if err != nil {
		return false
	}
	want, err := mysql.ParseMysqlGTIDSet(prior.GetGtid())
	return err == nil && got.Contain(want)
}

func TestCatchupReceiptRetainsTrueTransactionUntilFinalCheckpoint(t *testing.T) {
	_, scope := commandReceiptStore(t)
	const pipeline, source, epoch = "pipe", "source", uint64(2)
	target := &corev1alpha1.DataSource{Id: "target", Properties: map[string]string{
		database.AtomicReceiptSchemaProperty: "receipts", database.AtomicReceiptGCProperty: "true",
	}}
	retention := NewRetention(scope, catchupTestOrder)
	processor := &Engine{
		config: &runtimev1alpha1.PipelineConfig{
			Pipeline: &corev1alpha1.Pipeline{Id: pipeline, SourceId: source, Parameters: &corev1alpha1.PipelineParameters{PositionEpoch: epoch}},
			Pairs:    []*runtimev1alpha1.PairConfig{{Pair: &corev1alpha1.DataMediaPair{Id: "pair"}, Target: target}},
		},
		retention: retention,
	}
	gtid := catchupSourceSID + ":6"
	transaction := transactionIdentity(pipeline, source, gtid, "")
	batch := &datav1alpha1.DataBatch{
		Id: "replay-batch", PipelineId: pipeline, FullSyncId: "full-sync", Epoch: epoch, Generation: 1, Leadership: "lease",
		Position: &corev1alpha1.Position{Gtid: catchupSourceSID + ":1-5"},
		Events:   []*datav1alpha1.RowEvent{{PairId: "pair", Kind: "update", SourceGtid: gtid, TransactionId: transaction}},
	}
	register := func() {
		t.Helper()
		groups, err := processor.weightedGroups(batch)
		if err != nil {
			t.Fatal(err)
		}
		if err = processor.retain(batch, groups); err != nil {
			t.Fatal(err)
		}
	}
	register()
	batch.Generation, batch.Leadership = 2, "second-lease"
	register()
	checkpoint := &runtimev1alpha1.PipelineControl{
		Initialized: true, Generation: batch.Generation, Leadership: batch.Leadership, Epoch: epoch,
		Position: batch.Position.DeepCopy(), PipelineId: pipeline, SourceId: source, BatchId: batch.Id,
	}
	prefix := catchupReceiptPrefix(pipeline, atomicReceiptTarget{target.Id, "receipts"})
	read := func(want int) {
		t.Helper()
		page, items, _, err := retention.catchupReceiptPage(t.Context(), prefix, checkpoint)
		if err != nil || len(page) != want || len(items) != want*3 {
			t.Fatalf("catch-up page = %v, deletions = %v, err = %v, want %d receipts", page, items, err, want)
		}
		if want != 0 && page[0].ref.ID != processor.recordIdentity(target, transaction) {
			t.Fatalf("retained receipt uses a new identity: %v", page)
		}
		for _, item := range items {
			if !item.Delete {
				t.Fatalf("catch-up GC did not delete %q", item.Key)
			}
		}
		if want != 0 {
			if err := retention.atomic.Apply(items); err != nil {
				t.Fatal(err)
			}
		}
	}
	read(0) // Even a committed catch-up batch leaves its source checkpoint parked.
	if CatchupReceiptPassed(checkpoint, batch, catchupTestOrder) {
		t.Fatal("parked batch was fenced before the final checkpoint")
	}
	checkpoint.Position.Gtid = catchupSourceSID + ":1-5:7"
	read(0) // Other GTIDs advanced, but the transaction is still replayable.
	checkpoint.Position.Gtid = catchupSourceSID + ":1-6"
	checkpoint.BatchId = "barrier"
	if !CatchupReceiptPassed(checkpoint, batch, catchupTestOrder) {
		t.Fatal("committed barrier did not fence the replayed transaction")
	}
	read(1)
	read(0)
	// Existing receipts without proof must remain untouched. In particular,
	// an anonymous transaction cannot borrow the parked checkpoint or another
	// transaction's GTID to enter the new index.
	batch.Events[0].SourceGtid = ""
	register()
	read(0)
}

func TestCatchupReceiptPageScansPastUnconfirmedReceipts(t *testing.T) {
	_, scope := commandReceiptStore(t)
	retention := NewRetention(scope, catchupTestOrder)
	prefix := catchupReceiptPrefix("pipe", atomicReceiptTarget{"target", "receipts"})
	for index := range atomicReceiptGCPageSize + 1 {
		ref := catchupReceipt{ID: fmt.Sprintf("receipt-%04d", index), Epoch: 2, GTID: catchupSourceSID + ":99"}
		if index == atomicReceiptGCPageSize {
			ref.GTID = catchupSourceSID + ":6"
		}
		if err := scope.Save(fmt.Sprintf("%s%020d/%s", prefix, ref.Epoch, ref.ID), ref); err != nil {
			t.Fatal(err)
		}
	}
	checkpoint := &runtimev1alpha1.PipelineControl{Initialized: true, Epoch: 2, PipelineId: "pipe",
		Position: &corev1alpha1.Position{Gtid: catchupSourceSID + ":1-6"}}
	page, _, next, err := retention.catchupReceiptPage(t.Context(), prefix, checkpoint)
	if err != nil || len(page) != 0 || next == "" {
		t.Fatalf("first page = %v, next = %q, err = %v", page, next, err)
	}
	retention.advanceCatchupReceipts(prefix, next)
	page, items, next, err := retention.catchupReceiptPage(t.Context(), prefix, checkpoint)
	if err != nil || len(page) != 1 || next != "" || len(items) != 3 {
		t.Fatalf("last page = %v, next = %q, err = %v", page, next, err)
	}
	if err := scope.Apply(items); err != nil {
		t.Fatal(err)
	}
	retention.advanceCatchupReceipts(prefix, next)
	checkpoint.Epoch++
	checkpoint.Position = nil
	page, _, _, err = retention.catchupReceiptPage(t.Context(), prefix, checkpoint)
	if err != nil || len(page) != atomicReceiptGCPageSize {
		t.Fatalf("old epoch selected %d receipts, err = %v", len(page), err)
	}
}
