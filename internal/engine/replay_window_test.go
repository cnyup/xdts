package engine

import (
	"testing"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

func TestMediaReplayExtractsCapturedImages(t *testing.T) {
	table := &corev1alpha1.TableConfig{Schema: "shop", Name: "items"}
	source := &corev1alpha1.DataSource{Id: "source", Host: "127.0.0.1", Port: 3306, Username: "test"}
	target := &corev1alpha1.DataSource{Id: "target", Host: "127.0.0.1", Port: 3306, Username: "test"}
	processor, err := New(&runtimev1alpha1.PipelineConfig{
		Pipeline: &corev1alpha1.Pipeline{Id: "items", SourceId: source.Id, TargetId: target.Id, Parameters: &corev1alpha1.PipelineParameters{SelectorMode: "BINLOG", ConflictPolicy: "UPSERT"}},
		Channel:  &corev1alpha1.Channel{SyncMode: "FIELD", SyncConsistency: "MEDIA"},
		Pairs: []*runtimev1alpha1.PairConfig{{
			Pair:   &corev1alpha1.DataMediaPair{Id: "items", SourceTable: table, TargetTable: table},
			Source: source, Target: target,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer processor.Close()
	image := func(id, n int64) map[string]*valuev1alpha1.SQLValue {
		return map[string]*valuev1alpha1.SQLValue{
			"id": {Value: &valuev1alpha1.SQLValue_SignedValue{SignedValue: id}},
			"n":  {Value: &valuev1alpha1.SQLValue_SignedValue{SignedValue: n}},
		}
	}
	event := &datav1alpha1.RowEvent{
		Kind: "update", PairId: "items", Schema: "shop", Table: "items",
		Columns: []string{"id", "n"}, Keys: []string{"id"}, Before: image(1, 10), After: image(2, 20),
	}
	batch := &datav1alpha1.DataBatch{PipelineId: "items", Events: rewriteReplayEvents([]*datav1alpha1.RowEvent{event}, true)}
	extracted, _, err := processor.ExtractBatch(t.Context(), batch)
	if err != nil {
		t.Fatal(err)
	}
	rows := extracted.Events
	if len(rows) != 2 || rows[0].Kind != "delete" || rows[0].Before["id"].GetSignedValue() != 1 ||
		rows[1].Kind != "insert" || rows[1].After["id"].GetSignedValue() != 2 || rows[1].After["n"].GetSignedValue() != 20 {
		t.Fatalf("unexpected replay events: %v", rows)
	}
	delete(batch.Events[1].After, "n")
	if _, _, err := processor.ExtractBatch(t.Context(), batch); err == nil {
		t.Fatal("replay accepted an incomplete captured image")
	}
}
