package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/go-mysql-org/go-mysql/client"
	"xdts.io/mysql/internal/engine/database"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
)

// receiptQueries uses the same transaction for the receipt and business rows,
// including on cyclic edges where the loader uses a native MySQL session.
type receiptQueries struct {
	exec func(context.Context, string, ...any) error
	read func(context.Context, string, ...any) (string, error)
}

func txReceiptQueries(tx *sql.Tx) receiptQueries {
	return receiptQueries{
		exec: func(ctx context.Context, query string, args ...any) error {
			_, err := tx.ExecContext(ctx, query, args...)
			return err
		},
		read: func(ctx context.Context, query string, args ...any) (string, error) {
			var value string
			err := tx.QueryRowContext(ctx, query, args...).Scan(&value)
			return value, err
		},
	}
}

func nativeReceiptQueries(conn *client.Conn) receiptQueries {
	return receiptQueries{
		exec: func(ctx context.Context, query string, args ...any) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			result, err := conn.Execute(query, args...)
			if err == nil {
				result.Close()
			}
			return err
		},
		read: func(ctx context.Context, query string, args ...any) (string, error) {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			result, err := conn.Execute(query, args...)
			if err != nil {
				return "", err
			}
			defer result.Close()
			if result.RowNumber() != 1 {
				return "", sql.ErrNoRows
			}
			return result.GetString(0, 0)
		},
	}
}

func requireReceiptInBinlog(ctx context.Context, conn *client.Conn, tx receiptQueries, schema string) error {
	format, err := tx.read(ctx, "SELECT @@session.binlog_format")
	if err != nil || !strings.EqualFold(format, "ROW") {
		return errLoopUnavailable
	}
	status, err := conn.Execute("SHOW BINARY LOG STATUS")
	if err != nil {
		status, err = conn.Execute("SHOW MASTER STATUS")
	}
	if err != nil {
		return newDatabaseOperationError("cannot verify receipt binlog filters", err)
	}
	defer status.Close()
	include, includeErr := status.GetStringByName(0, "Binlog_Do_DB")
	exclude, excludeErr := status.GetStringByName(0, "Binlog_Ignore_DB")
	if includeErr != nil || excludeErr != nil {
		return errLoopUnavailable
	}
	if include == "" && exclude == "" {
		return nil
	}
	caseMode, err := tx.read(ctx, "SELECT @@lower_case_table_names")
	if err != nil {
		return newDatabaseOperationError("cannot verify receipt binlog filters", err)
	}
	if !receiptLoggedSchema(schema, include, exclude, caseMode != "0") {
		return errors.New("LOOP_CONTROL_UNAVAILABLE: binary log filters exclude the atomic receipt schema")
	}
	return nil
}

func receiptLoggedSchema(schema, include, exclude string, fold bool) bool {
	matches := func(list string) bool {
		for name := range strings.SplitSeq(list, ",") {
			name = strings.TrimSpace(name)
			if name == schema || fold && strings.EqualFold(name, schema) {
				return true
			}
		}
		return false
	}
	return (include == "" || matches(include)) && !matches(exclude)
}

type mysqlReceipt struct {
	schema, table, pipeline, id string
}

func (e *Engine) mysqlReceipt(source *core.DataSource, id string) (*mysqlReceipt, error) {
	schema := source.Properties[database.AtomicReceiptSchemaProperty]
	if schema == "" {
		return nil, nil
	}
	table, err := qualifiedTableName(schema, loadReceiptTable)
	if err != nil {
		return nil, err
	}
	return &mysqlReceipt{schema: schema, table: table, pipeline: e.config.Pipeline.Id, id: id}, nil
}

func (e *Engine) atomicReceiptOrigin(id string, events []*data.RowEvent) receiptOrigin {
	origin := receiptOrigin{Transaction: events[0].OriginTransactionId, Visited: events[0].VisitedSources}
	if origin.Transaction == "" {
		origin.Transaction = id
	}
	if len(origin.Visited) == 0 {
		origin.Visited = []string{e.config.Pipeline.SourceId}
	}
	return origin
}

// lockInnoDB pins each table definition until COMMIT, so ALTER TABLE cannot
// change its engine after validation. Receipt batches can span several schemas.
func lockInnoDB(ctx context.Context, tx receiptQueries, schema, table string) error {
	name, err := qualifiedTableName(schema, table)
	if err != nil {
		return err
	}
	if err = tx.exec(ctx, "SELECT 1 FROM "+name+" LIMIT 0"); err != nil {
		return newDatabaseOperationError("atomic receipt target table lock failed", err)
	}
	engine, err := tx.read(ctx, `SELECT ENGINE FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'
		AND (@@lower_case_table_names <> 0 OR (BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ?))`,
		schema, table, schema, table)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !strings.EqualFold(engine, "InnoDB") {
		return errors.New("atomic target receipts require InnoDB tables")
	}
	return newDatabaseOperationError("atomic receipt target storage engine check failed", err)
}

func (r *mysqlReceipt) claim(ctx context.Context, tx receiptQueries, origin receiptOrigin, events []*data.RowEvent) (batchReceipt, bool, error) {
	if err := lockInnoDB(ctx, tx, r.schema, loadReceiptTable); err != nil {
		return batchReceipt{}, false, err
	}
	// Identity and the column order are part of the durable receipt and binlog
	// formats. Reject a mis-provisioned table before inserting anything into it.
	layout, err := tx.read(ctx, `SELECT CONCAT(
		(SELECT GROUP_CONCAT(CONCAT(COLUMN_NAME,':',COLUMN_TYPE,':',IS_NULLABLE) ORDER BY ORDINAL_POSITION)
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?),
		'/',
		COALESCE((SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX)
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' AND SUB_PART IS NULL),''))`,
		r.schema, loadReceiptTable, r.schema, loadReceiptTable)
	if err != nil {
		return batchReceipt{}, false, newDatabaseOperationError("atomic receipt table layout check failed", err)
	}
	if layout != "pipeline_id:varbinary(128):NO,receipt_id:varbinary(67):NO,skipped:json:NO,origin:json:NO/pipeline_id,receipt_id" {
		return batchReceipt{}, false, errors.New("atomic receipt table layout does not match xdts_load_receipt")
	}
	body, err := json.Marshal(origin)
	if err != nil {
		return batchReceipt{}, false, err
	}
	// Inserting first serializes concurrent attempts for this identity. A loser
	// cannot move on to business SQL while the winner's outcome is undecided.
	err = tx.exec(ctx, "INSERT INTO "+r.table+" (pipeline_id,receipt_id,skipped,origin) VALUES (?,?,'[]',?)", r.pipeline, r.id, string(body))
	switch {
	case Classify(err) == CodeConflict:
		skipped, err := tx.read(ctx, "SELECT skipped FROM "+r.table+" WHERE pipeline_id=? AND receipt_id=? LOCK IN SHARE MODE", r.pipeline, r.id)
		if err != nil {
			return batchReceipt{}, false, newDatabaseOperationError("atomic target receipt read failed", err)
		}
		var receipt batchReceipt
		if err := json.Unmarshal([]byte(skipped), &receipt.Skipped); err != nil || receipt.Skipped == nil {
			return batchReceipt{}, false, errors.New("invalid atomic target receipt")
		}
		return receipt, true, nil
	case err != nil:
		return batchReceipt{}, false, newDatabaseOperationError("atomic target receipt insert failed", err)
	}
	type table struct{ schema, name string }
	seen := make(map[table]bool)
	for _, event := range events {
		target := table{event.Schema, event.Table}
		if seen[target] {
			continue
		}
		if err := lockInnoDB(ctx, tx, target.schema, target.name); err != nil {
			return batchReceipt{}, false, err
		}
		seen[target] = true
	}
	return batchReceipt{}, false, nil
}

func (r *mysqlReceipt) saveSkipped(ctx context.Context, tx receiptQueries, skipped []int) error {
	if len(skipped) == 0 {
		return nil
	}
	body, err := json.Marshal(skipped)
	if err != nil {
		return err
	}
	err = tx.exec(ctx, "UPDATE "+r.table+" SET skipped=? WHERE pipeline_id=? AND receipt_id=?", string(body), r.pipeline, r.id)
	return newDatabaseOperationError("atomic target receipt update failed", err)
}
