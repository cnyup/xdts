package engine

import (
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"

	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestAtomicReceiptPassedRequiresStrictlyNewerComparablePosition(t *testing.T) {
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"
	const otherSID = "74745b94-715d-402e-b784-94c09cc92587"
	checkpoint := &runtimev1alpha1.PipelineControl{Initialized: true, BatchId: "confirmed",
		Position: &corev1alpha1.Position{File: "mysql.000001", Offset: 20, Gtid: sid + ":1-10"}}
	order := func(next, prior *corev1alpha1.Position) bool {
		if prior.GetGtid() != "" {
			want, err := mysql.ParseMysqlGTIDSet(prior.GetGtid())
			if err != nil {
				return false
			}
			got, err := mysql.ParseMysqlGTIDSet(next.GetGtid())
			return err == nil && got.Contain(want)
		}
		return next.GetFile() == prior.GetFile() && next.GetOffset() >= prior.GetOffset()
	}
	for _, tc := range []struct {
		name, id string
		pos      *corev1alpha1.Position
		passed   bool
	}{
		{"exact batch with no position", "confirmed", nil, true},
		{"other batch with no position", "new", nil, false},
		{"older file offset", "new", &corev1alpha1.Position{File: "mysql.000001", Offset: 10}, true},
		{"same file offset", "new", &corev1alpha1.Position{File: "mysql.000001", Offset: 20}, false},
		{"missing file offset", "new", &corev1alpha1.Position{File: "mysql.000001"}, false},
		{"older GTID", "new", &corev1alpha1.Position{Gtid: sid + ":1-8"}, true},
		{"incomparable GTID", "new", &corev1alpha1.Position{File: "mysql.000001", Offset: 10, Gtid: otherSID + ":1-5"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := AtomicReceiptPassed(checkpoint, tc.id, tc.pos, order); got != tc.passed {
				t.Fatalf("passed = %v, want %v", got, tc.passed)
			}
		})
	}
}

func newReceiptRetention(t *testing.T) *Retention {
	t.Helper()
	db, err := store.NewSQLite(filepath.Join(t.TempDir(), "runtime.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return NewRetention(db, func(next, prior *corev1alpha1.Position) bool {
		return next.GetFile() == prior.GetFile() && next.GetOffset() >= prior.GetOffset()
	})
}

func TestAtomicReceiptGCRespectsCheckpointAndRetainsUnconfirmedReferences(t *testing.T) {
	retention := newReceiptRetention(t)
	target := atomicReceiptTarget{id: "target", schema: "receipts"}
	eligible := map[atomicReceiptTarget]*corev1alpha1.DataSource{target: {Id: target.id}}
	const pipeline = "pipe"
	for _, tc := range []struct {
		id, schema string
		epoch, pos uint32
	}{
		{"old-epoch", target.schema, 1, 100},
		{"passed", target.schema, 2, 5},
		{"same-position", target.schema, 2, 10},
		{"committed", target.schema, 2, 10},
		{"ahead", target.schema, 2, 20},
		{"different-schema", "older_receipts", 1, 5},
	} {
		batch := retainedBatch{ID: tc.id, Epoch: uint64(tc.epoch), File: "mysql.000001", Offset: tc.pos}
		receipt := atomicReceiptRef{ID: tc.id, TargetID: target.id, Schema: tc.schema}
		if err := retention.register(pipeline, batch, []string{tc.id}, nil, []atomicReceiptRef{receipt}); err != nil {
			t.Fatal(err)
		}
	}
	checkpoint := &runtimev1alpha1.PipelineControl{Epoch: 2, Initialized: true, BatchId: "committed", Position: &corev1alpha1.Position{File: "mysql.000001", Offset: 10}}
	if _, _, err := retention.retire(t.Context(), pipeline, 2, checkpoint); err != nil {
		t.Fatal(err)
	}
	collect := func() []atomicReceiptDeletion {
		t.Helper()
		pages, err := retention.atomicReceiptPage(t.Context(), pipeline, 2, checkpoint, eligible)
		if err != nil {
			t.Fatal(err)
		}
		return pages[target]
	}
	page := collect()
	ids := make([]string, 0, len(page))
	for _, item := range page {
		ids = append(ids, item.ref.ID)
	}
	if !slices.Equal(ids, []string{"old-epoch", "passed", "committed"}) {
		t.Fatalf("unexpected deletable receipts %v", ids)
	}
	if !slices.Equal(collect(), page) {
		t.Fatal("collecting candidates removed their pending references")
	}
	if err := retention.forgetAtomicReceipts(pipeline, page); err != nil {
		t.Fatal(err)
	}
	if err := retention.forgetAtomicReceipts(pipeline, page); err != nil {
		t.Fatal(err)
	}
	if remaining := collect(); len(remaining) != 0 {
		t.Fatalf("confirmed deletions were not removed from the manifest: %v", remaining)
	}
	var index retentionIndex
	if _, err := retention.records.Load(engineRecordKey(retentionKind, pipeline, retentionIndexName), &index); err != nil {
		t.Fatal(err)
	}
	ids = ids[:0]
	for _, batch := range index.Batches {
		ids = append(ids, batch.ID)
	}
	if !slices.Equal(ids, []string{"same-position", "ahead", "different-schema"}) {
		t.Fatalf("unexpected retained batches %v", ids)
	}
}

func TestAtomicReceiptGCDeletesAtMostOnePageOfReferences(t *testing.T) {
	retention := newReceiptRetention(t)
	const pipeline = "pipe"
	target := atomicReceiptTarget{id: "target", schema: "receipts"}
	eligible := map[atomicReceiptTarget]*corev1alpha1.DataSource{target: {Id: target.id}}
	var receipts []atomicReceiptRef
	var rows []string
	for i := range atomicReceiptGCPageSize + 3 {
		id := "receipt-" + strconv.Itoa(i)
		rows = append(rows, id)
		receipts = append(receipts, atomicReceiptRef{ID: id, TargetID: target.id, Schema: target.schema})
	}
	if err := retention.register(pipeline, retainedBatch{ID: "confirmed"}, rows, nil, receipts); err != nil {
		t.Fatal(err)
	}
	localReceipt := engineRecordKey("receipt", pipeline, rows[0])
	if err := retention.records.Save(localReceipt, batchReceipt{}); err != nil {
		t.Fatal(err)
	}
	checkpoint := &runtimev1alpha1.PipelineControl{Initialized: true, BatchId: "confirmed"}
	for _, size := range []int{atomicReceiptGCPageSize, 3, 0} {
		pages, err := retention.atomicReceiptPage(t.Context(), pipeline, 0, checkpoint, eligible)
		if err != nil {
			t.Fatal(err)
		}
		page := pages[target]
		if len(page) != size {
			t.Fatalf("got %d selected receipts, want %d", len(page), size)
		}
		if len(page) > 0 {
			if err := retention.forgetAtomicReceipts(pipeline, page); err != nil {
				t.Fatal(err)
			}
		}
	}
	var saved batchReceipt
	if found, err := retention.records.Load(localReceipt, &saved); err != nil || found {
		t.Fatalf("idle collection kept the local fallback record: found %v, err %v", found, err)
	}
	var index retentionIndex
	if found, err := retention.records.Load(engineRecordKey(retentionKind, pipeline, retentionIndexName), &index); err != nil || found {
		t.Fatalf("idle collection kept the local index: found %v, err %v", found, err)
	}
}
