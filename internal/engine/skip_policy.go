package engine

import (
	"context"

	"errors"

	"strconv"

	gomysql "github.com/go-sql-driver/mysql"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// skipReasonUpdateNoRow is the reason code of an update that found no row to change.
// It is not a server reply: the update ran, and the row it was for is not in the target.
const skipReasonUpdateNoRow = "update_no_row"

type rejectedDDLError struct{ code string }

// Error reports a fixed rejection message without remote SQL diagnostics.
func (e *rejectedDDLError) Error() string { return "target ddl was rejected" }
func (e *Engine) loadDDL(ctx context.Context, batch string, event *datav1alpha1.RowEvent, source *corev1alpha1.DataSource) error {
	batch = e.recordIdentity(source, batch)
	if err := e.loadDDLStrict(ctx, batch, event, source); err != nil {
		return errors.Join(errDDLFailed, err)
	}
	return nil
}

var errDDLFailed = errors.New("DDL_FAILED: target statement requires review")

// skippableRowErrorCode accepts only server errors that conclusively reject a row.
func skippableRowErrorCode(err error) (string, bool) {
	if mysqlError, ok := errors.AsType[*gomysql.MySQLError](err); ok {
		switch mysqlError.Number {
		case 1048, 1062, 1264, 1265, 1292, 1364, 1366, 1406, 1451, 1452, 3819, 4025:
			return "mysql_" + strconv.Itoa(int(mysqlError.Number)), true
		}
	}
	return "", false
}

func skippableDDLErrorCode(err error) (string, bool) {
	if mysqlError, ok := errors.AsType[*gomysql.MySQLError](err); ok {
		switch mysqlError.Number {
		case 1050, 1051, 1054, 1060, 1061, 1062, 1068, 1072, 1075, 1091, 1136, 1146, 1215, 1826, 1831, 3780, 3819:
			return "mysql_" + strconv.Itoa(int(mysqlError.Number)), true
		}
	}
	return "", false
}
