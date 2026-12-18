package engine

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"xdts.io/mysql/internal/engine/database"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestMySQLVerifyRangeMatchesFullAndRowCap(t *testing.T) {
	source := mysqlTestSource(t)
	pool, err := database.New(newDatabaseOperationError)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "USE xdts_test"); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.ExecContext(ctx, "CREATE TEMPORARY TABLE verify_range_fixture (id BIGINT PRIMARY KEY, body LONGBLOB) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 256; i++ {
		if _, err = conn.ExecContext(ctx, "INSERT INTO verify_range_fixture VALUES (?,?)", i, strings.Repeat("x", 4096)); err != nil {
			t.Fatal(err)
		}
	}
	shape := verifyShape{columns: []string{"id", "body"}, families: []string{runtime.VerifyFamilyNumber, runtime.VerifyFamilyBinary}, keys: []int{0}}
	query := "SELECT id, body FROM verify_range_fixture"
	filter := detailBuckets(1024, []uint32{1, 2, 3})
	full := map[string]bool{}
	expected := map[string]bool{}
	keyHasher := newVerifyHasher(verifyShape{columns: []string{"id"}, families: []string{runtime.VerifyFamilyNumber}, keys: []int{0}})
	if err = readVerifyTable(ctx, conn, query, 256, func(_ []string, raw []any) error {
		id := fmt.Sprint(raw[0])
		full[id] = true
		key := &value.SQLValue{Value: &value.SQLValue_DecimalValue{DecimalValue: id}}
		if _, ok := keyHasher.selectedImage([]*value.SQLValue{key}, false, filter); ok {
			expected[id] = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	picked := map[string]bool{}
	if err = digestVerifyRange(ctx, conn, "", "verify_range_fixture", "id", query, shape, 256, filter, func(_ []string, raw []any) error {
		picked[fmt.Sprint(raw[0])] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(expected, picked) || len(picked) >= len(full) {
		t.Fatalf("selected keys = %v, want %v (of %d)", picked, expected, len(full))
	}
	if err = digestVerifyRange(ctx, conn, "", "verify_range_fixture", "id", query, shape, 255, filter, func(_ []string, _ []any) error { return nil }); err == nil {
		t.Fatal("row cap bypassed")
	}
}

func TestMySQLRangePagesAndTransfer(t *testing.T) {
	source := mysqlTestSource(t)
	pool, err := database.New(newDatabaseOperationError)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db, err := pool.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range []string{
		"USE xdts_test",
		"CREATE TEMPORARY TABLE range_pages(id BIGINT UNSIGNED PRIMARY KEY, body LONGBLOB) ENGINE=InnoDB",
		"INSERT INTO range_pages WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM seq WHERE n<99) SELECT 18446744073709541616 + a.n*100 + b.n, REPEAT('x',2048) FROM seq a CROSS JOIN seq b",
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	bytesSent := func() uint64 {
		var name string
		var n uint64
		if err := conn.QueryRowContext(ctx, "SHOW SESSION STATUS LIKE 'Bytes_sent'").Scan(&name, &n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	shape := verifyShape{columns: []string{"id", "body"}, families: []string{runtime.VerifyFamilyNumber, runtime.VerifyFamilyBinary}, keys: []int{0}}
	query := "SELECT id, body FROM range_pages"
	filter := detailBuckets(16, []uint32{0})
	var expected, picked []string
	before := bytesSent()
	if err := readVerifyTable(ctx, conn, query+" ORDER BY id", 10000, func(_ []string, raw []any) error {
		var id string
		switch v := raw[0].(type) {
		case []byte:
			id = string(v)
		default:
			id = fmt.Sprint(v)
		}
		if filter.includes(int(hashPrefix([]byte("n"+id)) % 1024)) {
			expected = append(expected, id)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	middle := bytesSent()
	if err := digestVerifyRange(ctx, conn, "", "range_pages", "id", query, shape, 10000, filter, func(_ []string, raw []any) error {
		if v, ok := raw[0].([]byte); ok {
			picked = append(picked, string(v))
		} else {
			picked = append(picked, fmt.Sprint(raw[0]))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	after := bytesSent()
	t.Logf("10000 rows x 2048 B: full=%d B, sparse=%d B, matches=%d", middle-before, after-middle, len(picked))
	if len(expected) < 256 || !reflect.DeepEqual(expected, picked) || after-middle >= (middle-before)/2 {
		t.Fatalf("transfer or keys differ: %d vs %d", len(expected), len(picked))
	}
	if err := digestVerifyRange(ctx, conn, "", "range_pages", "id", query, shape, 8192, filter, func([]string, []any) error { return nil }); err == nil {
		t.Fatal("page boundary bypassed cap")
	}
}
