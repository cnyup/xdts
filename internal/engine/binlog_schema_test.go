package engine

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"

	"xdts.io/mysql/internal/store"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestHistoricalBinlogDefinitionRequiresCompleteMetadata(t *testing.T) {
	table := &replication.TableMapEvent{
		ColumnCount: 3, ColumnName: [][]byte{[]byte("id"), []byte("text"), []byte("labels")},
		ColumnType:    []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_STRING},
		ColumnMeta:    []uint16{0, 16, uint16(mysql.MYSQL_TYPE_ENUM)<<8 | 1},
		ColumnCharset: []uint64{63}, EnumSetDefaultCharset: []uint64{255},
		EnumStrValue: [][][]byte{{[]byte("second"), []byte("first")}}, SignednessBitmap: []byte{0x80},
		PrimaryKey: []uint64{0}, PrimaryKeyPrefix: []uint64{0},
	}
	columns, err := historicalBinlogColumns(table)
	if err != nil || len(columns) != 3 || !columns[0].Unsigned || columns[1].collation != 63 ||
		columns[2].collation != 255 || !slices.Equal(columns[2].Labels, []string{"second", "first"}) {
		t.Fatalf("historical columns lost metadata: %+v, %v", columns, err)
	}
	for _, mutate := range []func(*replication.TableMapEvent){
		func(e *replication.TableMapEvent) { e.ColumnName = e.ColumnName[:1] },
		func(e *replication.TableMapEvent) { e.SignednessBitmap = nil },
		func(e *replication.TableMapEvent) { e.ColumnCharset = nil },
		func(e *replication.TableMapEvent) { e.EnumSetDefaultCharset = []uint64{255, 1, 8} },
		func(e *replication.TableMapEvent) { e.EnumStrValue = nil },
	} {
		incomplete := *table
		mutate(&incomplete)
		if _, err := historicalBinlogColumns(&incomplete); err == nil {
			t.Fatalf("accepted incomplete table map: %+v", incomplete)
		}
	}
	changed := *table
	changed.EnumStrValue = [][][]byte{{[]byte("first"), []byte("second")}}
	if sameBinlogDefinition(table, &changed) {
		t.Fatal("table definitions with reordered enum labels were treated as identical")
	}
}

// XDTS_TEST_HISTORY_MYSQL_DSN targets a disposable MySQL server with a FULL row
// metadata Binlog and GTIDs. The test creates and drops two private schemas.
func TestHistoricalBinlogSelectFromMySQL(t *testing.T) {
	dsn := os.Getenv("XDTS_TEST_HISTORY_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set XDTS_TEST_HISTORY_MYSQL_DSN to run the MySQL history regression")
	}
	config, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	host, portText, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" {
		t.Fatal("test requires a TCP database connection")
	}
	port, err := strconv.ParseInt(portText, 10, 32)
	if err != nil {
		t.Fatal("invalid test database port")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("cannot open test database")
	}
	defer db.Close()
	ctx := t.Context()
	var metadata string
	if err := db.QueryRowContext(ctx, "SELECT @@global.binlog_row_metadata").Scan(&metadata); err != nil || metadata != "FULL" {
		t.Fatal("test requires binlog_row_metadata=FULL")
	}
	query := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	sourceName, targetName := "schema_history_"+suffix, "schema_target_"+suffix
	for _, schema := range []string{sourceName, targetName} {
		query("CREATE DATABASE " + schema)
		defer func() { _, _ = db.Exec("DROP DATABASE " + schema) }()
		charset := "utf8mb4"
		if schema == sourceName {
			charset = "utf16"
		}
		query(fmt.Sprintf(`CREATE TABLE %s.items (
			id BIGINT UNSIGNED, shard INT, previous ENUM('café','naïve') CHARACTER SET latin1,
			body VARBINARY(20), wide TEXT CHARACTER SET %s, PRIMARY KEY(shard,id))`, schema, charset))
	}
	source := &corev1alpha1.DataSource{Id: "source", Host: host, Port: port, Username: config.User, Password: config.Passwd}
	target := source.DeepCopy()
	target.Id = "target"
	state, err := store.NewSQLite(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	open := func(syncDDL bool) *Engine {
		t.Helper()
		e, err := New(&runtimev1alpha1.PipelineConfig{
			Pipeline: &corev1alpha1.Pipeline{Id: "history-test", SourceId: source.Id, TargetId: target.Id,
				Parameters: &corev1alpha1.PipelineParameters{ServerId: 18103, SelectorMode: "BINLOG", SyncDdl: syncDDL, ConflictPolicy: "UPSERT"}},
			Channel: &corev1alpha1.Channel{SyncMode: "ROW", SyncConsistency: "BASE"},
			Pairs: []*runtimev1alpha1.PairConfig{{Source: source, Target: target,
				Pair: &corev1alpha1.DataMediaPair{Id: "items", SourceTable: &corev1alpha1.TableConfig{Schema: sourceName, Name: "items"},
					TargetTable: &corev1alpha1.TableConfig{Schema: targetName, Name: "items"}}}},
		}, WithStore(state))
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := open(true)
	t.Cleanup(func() { _ = e.Close() })
	position := func() *corev1alpha1.Position {
		t.Helper()
		pos, err := e.CurrentPosition(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return pos
	}
	start := position()
	query("INSERT INTO " + sourceName + ".items VALUES (18446744073709551615,1,'café',0xFF10,'历史')")
	oldCommit := position()
	query("ALTER TABLE " + sourceName + ".items ADD COLUMN flag INT NOT NULL DEFAULT 9")
	query("INSERT INTO " + sourceName + ".items VALUES (1,2,'naïve',0xAC00,'后来',12)")
	high := position()
	apply := func(batch *datav1alpha1.DataBatch) error {
		if len(batch.Events) == 0 {
			return nil
		}
		extracted, _, err := e.ExtractBatch(ctx, batch)
		if err != nil {
			return err
		}
		transformed, _, err := e.TransformBatch(ctx, extracted)
		if err != nil {
			return err
		}
		_, err = e.LoadBatch(ctx, transformed)
		if err != nil {
			for _, event := range transformed.Events {
				if event.Kind == "ddl" {
					t.Logf("failed to apply %s", event.Sql)
				}
			}
		}
		return err
	}
	var checkpoint *corev1alpha1.Position
	if err := e.ReplayThrough(ctx, start, oldCommit.Gtid, func(_ context.Context, batch *datav1alpha1.DataBatch) error {
		checkpoint = batch.Position.DeepCopy()
		return apply(batch)
	}); err != nil {
		t.Fatal(err)
	}
	if checkpoint.GetGtid() != oldCommit.Gtid {
		t.Fatalf("did not persist the expected pre-DDL checkpoint: %v", checkpoint)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = open(true)
	if err := e.ReplayThrough(ctx, checkpoint, high.Gtid, func(_ context.Context, batch *datav1alpha1.DataBatch) error { return apply(batch) }); err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, "SELECT CONCAT(id), shard, previous, HEX(body), wide, flag FROM "+targetName+".items ORDER BY shard")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id, label, binary, text string
		var shard, flag int
		if err := rows.Scan(&id, &shard, &label, &binary, &text, &flag); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s,%d,%s,%s,%s,%d", id, shard, label, binary, text, flag))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	want := []string{"18446744073709551615,1,café,FF10,历史,9", "1,2,naïve,AC00,后来,12"}
	if !slices.Equal(got, want) {
		t.Fatalf("historical rows differ from their original values: got %v, want %v", got, want)
	}
	query("ALTER TABLE " + sourceName + ".items RENAME COLUMN previous TO present")
	query("ALTER TABLE " + sourceName + ".items MODIFY COLUMN present ENUM('naïve','café') CHARACTER SET latin1")
	query("INSERT INTO " + sourceName + ".items VALUES (2,3,'naïve',0x00,'重命名',14)")
	latest := position()
	withoutDDL := open(false)
	defer withoutDDL.Close()
	var selected []*datav1alpha1.RowEvent
	if err := withoutDDL.ReplayThrough(ctx, start, latest.Gtid, func(_ context.Context, batch *datav1alpha1.DataBatch) error {
		selected = append(selected, batch.Events...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(selected) != 3 || selected[0].After["previous"].GetStringValue() != "café" ||
		selected[1].After["previous"].GetStringValue() != "naïve" || selected[2].After["present"].GetStringValue() != "naïve" ||
		!slices.Equal(selected[0].Keys, []string{"shard", "id"}) {
		t.Fatalf("historical definitions were lost while ignoring DDL: %v", selected)
	}
}
