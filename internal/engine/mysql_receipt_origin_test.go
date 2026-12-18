package engine

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"xdts.io/mysql/internal/engine/database"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const exampleOriginJSON = `{"transaction":"root","visited":["a","b"]}`

func receiptRows(schema string, payload any) *replication.RowsEvent {
	return &replication.RowsEvent{
		ColumnCount: 4,
		Table: &replication.TableMapEvent{Schema: []byte(schema), Table: []byte(loadReceiptTable),
			ColumnType: []byte{mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_JSON, mysql.MYSQL_TYPE_JSON}},
		Rows: [][]any{{"pipeline", "receipt", "[]", payload}},
	}
}

func TestDecodeReceiptOrigin(t *testing.T) {
	for _, payload := range []any{exampleOriginJSON, []byte(exampleOriginJSON)} {
		origin, err := decodeReceiptOrigin(receiptRows("receipts", payload), "c")
		if err != nil || origin.Transaction != "root" || !slices.Equal(origin.Visited, []string{"a", "b"}) {
			t.Fatalf("decode receipt origin: %v, %v", origin, err)
		}
	}
	for _, payload := range []any{
		&replication.JsonDiff{},
		`{"transaction":"root","visited":["c"]}`,
		`{"transaction":"root","visited":["a","a"]}`,
		`{"transaction":"invalid route","visited":["a"]}`,
		`{"transaction":"root","visited":[]}`,
	} {
		if origin, err := decodeReceiptOrigin(receiptRows("receipts", payload), "c"); !errors.Is(err, errReceiptOrigin) || origin != nil {
			t.Fatalf("accepted invalid receipt origin: %v, %v", origin, err)
		}
	}
}

func TestBinlogRecognizesOnlyReceiptInsertsAndResetsAtCommit(t *testing.T) {
	const sid = "1c83f4e3-f3ac-11e5-8d18-00163e1fac98"
	start := &corev1alpha1.Position{Gtid: sid + ":1"}
	xid := func(set string) *replication.BinlogEvent {
		t.Helper()
		gtids, err := mysql.ParseMysqlGTIDSet(sid + set)
		if err != nil {
			t.Fatal(err)
		}
		return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: replication.XID_EVENT}, Event: &replication.XIDEvent{GSet: gtids}}
	}
	row := func(kind replication.EventType, schema, payload string) *replication.BinlogEvent {
		return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: kind}, Event: receiptRows(schema, payload)}
	}
	currentInsert := row(replication.WRITE_ROWS_EVENTv2, "receipts", exampleOriginJSON)
	tx1 := []*replication.BinlogEvent{
		row(replication.WRITE_ROWS_EVENTv2, "Receipts", "ignored"), currentInsert,
		row(replication.UPDATE_ROWS_EVENTv2, "receipts", "ignored"), xid(":1-2"),
	}
	processor := &Engine{config: &runtimev1alpha1.PipelineConfig{Channel: &corev1alpha1.Channel{},
		Pipeline: &corev1alpha1.Pipeline{Id: "pipeline", Parameters: &corev1alpha1.PipelineParameters{}}}}
	source := &corev1alpha1.DataSource{Id: "c", Properties: map[string]string{database.AtomicReceiptSchemaProperty: "receipts"}}
	for _, tc := range []struct {
		name   string
		second []*replication.BinlogEvent
		want   error
	}{
		{"receipt insert after commit", []*replication.BinlogEvent{currentInsert, xid(":1-3")}, errBinlogBoundReached},
		{"invalid insert from configured schema", []*replication.BinlogEvent{row(replication.WRITE_ROWS_EVENTv2, "receipts", "malformed")}, errReceiptOrigin},
		{"multiple inserts before commit", []*replication.BinlogEvent{currentInsert, currentInsert}, errMultipleReceiptOrigins},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, err := newReplayWindow(sid+":1-3", start.Gtid)
			if err != nil {
				t.Fatal(err)
			}
			stream := &replayTestStream{events: append(slices.Clone(tx1), tc.second...)}
			err = processor.readBinlog(t.Context(), source, start, stream, bound, func(batch *datav1alpha1.DataBatch) error {
				if len(batch.Events) != 0 {
					t.Errorf("receipt table passed through pipeline: %v", batch.Events)
				}
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("read binlog: got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRouteTransactionUsesAtomicReceiptWithoutLocalProvenance(t *testing.T) {
	processor := &Engine{config: &runtimev1alpha1.PipelineConfig{LoopProtected: true, Pipeline: &corev1alpha1.Pipeline{Id: "p", TargetId: "d"}}}
	rows := []*datav1alpha1.RowEvent{{Kind: "insert"}}
	origin := &receiptOrigin{Transaction: "root", Visited: []string{"a", "b"}}
	selected, err := processor.routeTransaction(t.Context(), rows, "c", "my-gtid", "c-tx", time.Time{}, origin)
	if err != nil || len(selected) != 1 {
		t.Fatalf("route with atomic receipt: %v, %v", selected, err)
	}
	if !slices.Equal(selected[0].VisitedSources, []string{"a", "b", "c"}) || selected[0].OriginTransactionId != "root" || selected[0].TransactionId != "c-tx" {
		t.Fatalf("unexpected provenance: %v", selected[0])
	}
	processor.config.Pipeline.TargetId = "a"
	selected, err = processor.routeTransaction(t.Context(), rows, "c", "my-gtid", "c-tx", time.Time{}, origin)
	if err != nil || len(selected) != 0 || processor.TakeLoopFiltered() != 1 {
		t.Fatalf("transaction routed back to an already visited target: %v, %v", selected, err)
	}
	if _, err = processor.routeTransaction(t.Context(), rows, "c", "my-gtid", "c-tx", time.Time{}, nil); !errors.Is(err, errLoopUnavailable) {
		t.Fatalf("legacy path bypassed the local provenance requirement: %v", err)
	}
}

func TestLoadBatchRejectsCaseAliasOfReceiptTable(t *testing.T) {
	source := &corev1alpha1.DataSource{Id: "source", Host: "127.0.0.1", Port: 3306, Username: "test"}
	target := &corev1alpha1.DataSource{Id: "target", Host: "127.0.0.1", Port: 3306, Username: "test",
		Properties: map[string]string{database.AtomicReceiptSchemaProperty: "control"}}
	table := &corev1alpha1.TableConfig{Schema: "control", Name: "*"}
	processor, err := New(&runtimev1alpha1.PipelineConfig{
		Pipeline: &corev1alpha1.Pipeline{Id: "p", SourceId: source.Id, TargetId: target.Id, Parameters: &corev1alpha1.PipelineParameters{SyncDdl: true}},
		Channel:  &corev1alpha1.Channel{},
		Pairs:    []*runtimev1alpha1.PairConfig{{Source: source, Target: target, Pair: &corev1alpha1.DataMediaPair{Id: "mapping", SourceTable: table, TargetTable: table}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = processor.Close() })
	for _, tc := range []struct {
		name string
		row  *datav1alpha1.RowEvent
		want string
	}{
		{"DML", &datav1alpha1.RowEvent{PairId: "mapping", Schema: table.Schema, Table: "XDTS_LOAD_RECEIPT", Kind: "insert"}, "reserved internal table"},
		{"DDL", &datav1alpha1.RowEvent{PairId: "mapping", Schema: table.Schema, Table: "items", Kind: "ddl", Sql: "RENAME TABLE control.items TO control.XDTS_LOAD_RECEIPT"}, "unassigned target table"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := processor.validateLoadBatch(&datav1alpha1.DataBatch{Events: []*datav1alpha1.RowEvent{tc.row}}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unexpected result for reserved receipt table: %v", err)
			}
		})
	}
}
