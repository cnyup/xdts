package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

type replayTestStream struct {
	events []*replication.BinlogEvent
}

func (s *replayTestStream) GetEvent(context.Context) (*replication.BinlogEvent, error) {
	if len(s.events) == 0 {
		return nil, errors.New("binlog read ran past the test events")
	}
	event := s.events[0]
	s.events = s.events[1:]
	return event, nil
}

func TestBoundedBinlogFlushesAnUnmappedBoundary(t *testing.T) {
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"
	start := &corev1alpha1.Position{File: "bin.000001", Offset: 4, Gtid: sid + ":1"}
	bound, err := newReplayWindow(sid+":1-3", start.Gtid)
	if err != nil {
		t.Fatal(err)
	}
	xid := func(offset uint32, set string) *replication.BinlogEvent {
		t.Helper()
		gtids, err := mysql.ParseGTIDSet("mysql", sid+set)
		if err != nil {
			t.Fatal(err)
		}
		return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.XID_EVENT, LogPos: offset}, Event: &replication.XIDEvent{GSet: gtids}}
	}
	stream := &replayTestStream{events: []*replication.BinlogEvent{xid(8, ":1-2"), xid(12, ":1-3"), xid(16, ":1-4")}}
	e := &Engine{config: &runtimev1alpha1.PipelineConfig{
		Pipeline: &corev1alpha1.Pipeline{Id: "items", Parameters: &corev1alpha1.PipelineParameters{BatchSize: 1000}},
		Channel:  &corev1alpha1.Channel{},
	}}
	var emitted []*datav1alpha1.DataBatch
	err = e.readBinlog(t.Context(), &corev1alpha1.DataSource{Id: "source"}, start, stream, bound, func(batch *datav1alpha1.DataBatch) error {
		emitted = append(emitted, batch)
		return nil
	})
	if !errors.Is(err, errBinlogBoundReached) || len(stream.events) != 1 || len(emitted) != 1 {
		t.Fatalf("bounded replay: %v, unread events %d, emitted batches %v", err, len(stream.events), emitted)
	}
	if batch := emitted[0]; len(batch.Events) != 0 || batch.Position.Gtid != sid+":1-3" || batch.Position.Offset != 12 {
		t.Fatalf("unexpected final batch %v", batch)
	}
}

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
