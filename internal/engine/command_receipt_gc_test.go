package engine

import (
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func commandReceiptStore(t *testing.T) (*store.SQLite, *store.Scope) {
	t.Helper()
	db, err := store.NewSQLite(filepath.Join(t.TempDir(), "runtime.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	scope, err := store.NewScope(db, "node/pipelines/pipe")
	if err != nil {
		t.Fatal(err)
	}
	return db, scope
}

func TestCommandReceiptPageRequiresFenceAndExactTerminatedCommand(t *testing.T) {
	db, scope := commandReceiptStore(t)
	otherScope, err := store.NewScope(db, "node/pipelines/pipe-2")
	if err != nil {
		t.Fatal(err)
	}
	const pipeline = "pipe"
	target := &corev1alpha1.DataSource{Id: "target"}
	prefix := commandReceiptPrefix(pipeline, atomicReceiptTarget{id: target.Id, schema: "receipts"})
	checkpoint := &runtimev1alpha1.PipelineControl{PipelineId: pipeline, SourceId: "source", Epoch: 10, Generation: 10, Leadership: "leader", Initialized: true}
	complete := checkpoint.DeepCopy()
	complete.CorrelationId = "command"
	add := func(storage *store.Scope, epoch, gen uint64, command, id string) string {
		t.Helper()
		key := commandReceiptFence(prefix, epoch, gen) + "/" + command + "/" + id
		if err := storage.Save(key, nil); err != nil {
			t.Fatal(err)
		}
		return key
	}
	olderEpoch := add(scope, 2, ^uint64(0), "old-job", "old-epoch")
	olderGeneration := add(scope, 10, 9, "retry", "old-generation")
	confirmed := add(scope, 10, 10, "command", "committed")
	add(scope, 10, 10, "command0", "different-command")
	add(scope, 10, 11, "command", "newer-generation")
	add(scope, 11, 1, "command", "newer-epoch")
	add(otherScope, 1, 1, "command", "other-scope")
	assertPage := func(proof *runtimev1alpha1.PipelineControl, limit int, want ...string) {
		t.Helper()
		got, err := commandReceiptPage(t.Context(), scope, prefix, checkpoint, proof, limit)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("receipt keys = %v, err = %v, want %v", got, err, want)
		}
	}
	assertPage(nil, 256, olderEpoch, olderGeneration)
	wrongLeader := complete.DeepCopy()
	wrongLeader.Leadership = "superseded"
	assertPage(wrongLeader, 256, olderEpoch, olderGeneration)
	assertPage(complete, 256, olderEpoch, olderGeneration, confirmed)
	// A retry of the same snapshot keeps the first generation's receipts.
	checkpoint.SnapshotGeneration = checkpoint.Generation
	checkpoint.Generation, checkpoint.Leadership = 12, "new-leader"
	assertPage(complete, 256, olderEpoch, olderGeneration)
	complete = checkpoint.DeepCopy()
	complete.CorrelationId = "command"
	wrongSnapshot := complete.DeepCopy()
	wrongSnapshot.SnapshotGeneration = 11
	assertPage(wrongSnapshot, 256, olderEpoch, olderGeneration)
	assertPage(complete, 256, olderEpoch, olderGeneration, confirmed)
	assertPage(complete, 1, olderEpoch)
	assertPage(complete, 256, olderEpoch, olderGeneration, confirmed) // Selection leaves the keys for retry.
	ids, items, err := commandReceiptDeletions(pipeline, target, prefix, []string{olderEpoch, olderGeneration, confirmed})
	if err != nil || len(ids) != 3 || len(items) != 9 {
		t.Fatalf("deletions = %v, writes = %v, err = %v", ids, items, err)
	}
	wantID := sqlReceiptIdentity(target, 2, "old-epoch")
	if ids[0].ref.ID != wantID {
		t.Fatalf("older receipt = %q, want %q", ids[0].ref.ID, wantID)
	}
	if err := scope.Apply(items); err != nil {
		t.Fatal(err)
	}
	assertPage(complete, 256)
	checkpoint.Generation, checkpoint.SnapshotGeneration = 13, 0
	assertPage(nil, 256,
		commandReceiptFence(prefix, 10, 10)+"/command0/different-command",
		commandReceiptFence(prefix, 10, 11)+"/command/newer-generation")
}

func TestCommandReceiptRegistrationKeepsBinlogReplayOutOfJobIndex(t *testing.T) {
	_, scope := commandReceiptStore(t)
	const epoch = uint64(4)
	target := &corev1alpha1.DataSource{Id: "target", Properties: map[string]string{
		database.AtomicReceiptSchemaProperty: "receipts", database.AtomicReceiptGCProperty: "true", database.AtomicCommandReceiptGCProperty: "true",
	}}
	processor := &Engine{
		config: &runtimev1alpha1.PipelineConfig{
			Pipeline: &corev1alpha1.Pipeline{Id: "pipe", Parameters: &corev1alpha1.PipelineParameters{PositionEpoch: epoch}},
			Pairs:    []*runtimev1alpha1.PairConfig{{Pair: &corev1alpha1.DataMediaPair{Id: "pair"}, Target: target}},
		},
		retention: NewRetention(scope, func(_, _ *corev1alpha1.Position) bool { return false }),
	}
	for _, test := range []struct {
		id, tx, kind                   string
		generation, snapshotGeneration uint64
		optIn, invalid                 bool
	}{
		{id: "snapshot", kind: "insert", generation: 2, snapshotGeneration: 2, optIn: true},
		{id: "snapshot", kind: "insert", generation: 5, snapshotGeneration: 2, optIn: true},
		{id: "invalid-fence", kind: "insert", generation: 2, snapshotGeneration: 3, optIn: true, invalid: true},
		{id: "key-delete", kind: "delete", generation: 2, optIn: true},
		{id: "replay", tx: "replay", kind: "insert", generation: 2, optIn: true},
		{id: "ddl", kind: "ddl", generation: 2, optIn: true},
		{id: "unleased", kind: "insert", optIn: true},
		{id: "disabled", kind: "insert", generation: 2},
	} {
		target.Properties[database.AtomicCommandReceiptGCProperty] = strconv.FormatBool(test.optIn)
		batch := &datav1alpha1.DataBatch{PipelineId: "pipe", Id: test.id, FullSyncId: "job", Epoch: epoch, Generation: test.generation, Leadership: "lease",
			SnapshotGeneration: test.snapshotGeneration,
			Events:             []*datav1alpha1.RowEvent{{PairId: "pair", Kind: test.kind, TransactionId: test.tx}}}
		groups, err := processor.weightedGroups(batch)
		if err != nil {
			t.Fatal(err)
		}
		if err := processor.retain(batch, groups); (err != nil) != test.invalid {
			t.Fatalf("registering %q with snapshot generation %d and generation %d returned %v", test.id, test.snapshotGeneration, test.generation, err)
		}
	}
	prefix := commandReceiptPrefix("pipe", atomicReceiptTarget{id: target.Id, schema: "receipts"})
	keys, err := scope.KeysInRange(t.Context(), prefix, prefix+"0", 256)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		commandReceiptFence(prefix, epoch, 2) + "/job/key-delete",
		commandReceiptFence(prefix, epoch, 2) + "/job/snapshot",
	}
	if !slices.Equal(keys, want) {
		t.Fatalf("tracked command batches = %v, want %v", keys, want)
	}
}
