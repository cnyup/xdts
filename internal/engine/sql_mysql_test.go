package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/store"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

// TestMySQLMixedCommit runs only against a disposable loopback MySQL service.
func TestMySQLMixedCommit(t *testing.T) {
	port := os.Getenv("XDTS_TEST_MYSQL_PORT")
	if port == "" {
		t.Skip("set XDTS_TEST_MYSQL_PORT to the isolated MySQL service port")
	}
	p, err := strconv.ParseInt(port, 10, 32)
	if err != nil || p < 1 || p > 65535 {
		t.Fatal("invalid port")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	local, err := store.NewSQLite(filepath.Join(t.TempDir(), "receipts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	pool, err := database.New(newDatabaseOperationError)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	source := &core.DataSource{Id: "target", Host: "127.0.0.1", Port: p, Username: "integration", Password: os.Getenv("XDTS_TEST_MYSQL_PASSWORD")}
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(ctx, "CREATE TEMPORARY TABLE xdts_test.orders (id INT PRIMARY KEY, n INT NOT NULL CHECK (n >= 0)) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	e := &Engine{databases: pool, store: local, config: &runtime.PipelineConfig{Channel: &core.Channel{SyncMode: "FIELD"}, Pipeline: &core.Pipeline{Id: "orders", Parameters: &core.PipelineParameters{ConflictPolicy: "UPSERT", LoadBatchSize: 10}}}}
	num := func(n int64) *value.SQLValue {
		return &value.SQLValue{Value: &value.SQLValue_SignedValue{SignedValue: n}}
	}
	row := func(kind string, id, n int64) *data.RowEvent {
		return &data.RowEvent{Schema: "xdts_test", Table: "orders", Kind: kind, Keys: []string{"id"}, Before: map[string]*value.SQLValue{"id": num(id)}, After: map[string]*value.SQLValue{"id": num(id), "n": num(n)}}
	}
	batch := []*data.RowEvent{row("insert", 1, 1), row("insert", 2, 2), row("update", 1, 10), row("insert", 3, 3), row("insert", 4, 4), row("update", 2, -1)}
	check := func(count, sum int) {
		t.Helper()
		var got, total int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(SUM(n),0) FROM xdts_test.orders").Scan(&got, &total); err != nil || got != count || total != sum {
			t.Fatalf("rows=%d sum=%d err=%v", got, total, err)
		}
	}
	if err := e.loadTarget(ctx, source, "mixed", batch); err == nil {
		t.Fatal("expected CHECK constraint failure")
	}
	check(0, 0)
	batch[5] = row("update", 2, 20)
	for i := range 2 {
		if err := e.loadTarget(ctx, source, "mixed", batch); err != nil {
			t.Fatal(fmt.Errorf("attempt %d: %w", i, err))
		}
		check(4, 37)
	}
}
