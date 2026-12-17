package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log/slog"
	"time"

	core "xdts.io/mysql/proto/core/v1alpha1"
)

// consistentView coordinates a dedicated lock connection with the scan
// connection. Discard the former on cleanup failure so a pooled session can
// never retain a global read lock.
func (e *Engine) consistentView(ctx context.Context, db *sql.DB, scan *sql.Conn, tables []snapshotTable) (*core.Position, error) {
	lock, err := db.Conn(ctx)
	if err != nil {
		return nil, newDatabaseOperationError("snapshot lock connection failed", err)
	}
	defer lock.Close()
	defer lock.Raw(func(any) error { return driver.ErrBadConn })
	if _, err = scan.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		return nil, newDatabaseOperationError("snapshot isolation failed", err)
	}
	if _, err = lock.ExecContext(ctx, "FLUSH TABLES WITH READ LOCK"); err != nil {
		return nil, newDatabaseOperationError("snapshot read lock failed", err)
	}
	acquired := time.Now()
	defer func() {
		slog.Info("snapshot read lock released", slog.String("pipeline_id", e.config.Pipeline.Id), slog.Duration("lock_duration", time.Since(acquired)))
	}()
	if _, err = scan.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		return nil, newDatabaseOperationError("start consistent snapshot failed", err)
	}
	if err = lockSnapshotTables(ctx, scan, tables); err != nil {
		return nil, err
	}
	pos, err := readCurrentPosition(ctx, lock)
	if err != nil {
		return nil, err
	}
	if pos.Gtid == "" {
		return nil, permanentError("consistent snapshot requires GTID")
	}
	var mode string
	if err = lock.QueryRowContext(ctx, "SELECT @@global.gtid_mode").Scan(&mode); err != nil || mode != "ON" {
		return nil, errors.New("consistent snapshot requires GTID mode ON")
	}
	if _, err = lock.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
		return nil, newDatabaseOperationError("unlock snapshot failed", err)
	}
	return pos, nil
}
