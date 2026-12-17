package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"xdts.io/mysql/internal/store"

	binlogmysql "github.com/go-mysql-org/go-mysql/mysql"
	gomysql "github.com/go-sql-driver/mysql"
)

// databaseOperationError retains only diagnostic facts. Server messages, query text,
// row values, DSNs and network addresses must never enter a reported error.
type databaseOperationError struct {
	operation, class, causeType, reason, sqlState string
	endpointID, schema, table                     string
	code                                          uint16
	cancellation                                  error
}

// Error formats sanitized database diagnostics without remote messages.
func (e *databaseOperationError) Error() string {
	detail := e.reason
	if e.code != 0 {
		detail += "; mysql_code=" + strconv.Itoa(int(e.code))
	}
	if e.sqlState != "" {
		detail += "; sql_state=" + e.sqlState
	}
	return e.operation + ": " + detail
}

// Unwrap exposes cancellation errors for context-aware callers.
func (e *databaseOperationError) Unwrap() error { return e.cancellation }

func newDatabaseOperationError(operation string, cause error) error {
	if cause == nil {
		return nil
	}
	failure := &databaseOperationError{operation: operation, class: "database_error", reason: "database operation rejected", causeType: reflect.TypeOf(cause).String()}
	if server, ok := errors.AsType[*gomysql.MySQLError](cause); ok {
		failure.code, failure.sqlState = server.Number, sanitizeSQLState(string(server.SQLState[:]))
	} else if server, ok := errors.AsType[*binlogmysql.MyError](cause); ok {
		failure.code, failure.sqlState = server.Code, sanitizeSQLState(server.State)
	}
	if failure.code != 0 {
		failure.class, failure.reason = "mysql_error", mysqlErrorReason(failure.code)
		return failure
	}
	switch {
	case errors.Is(cause, context.Canceled):
		failure.class, failure.reason, failure.cancellation = "canceled", "operation canceled", context.Canceled
	case errors.Is(cause, context.DeadlineExceeded):
		failure.class, failure.reason, failure.cancellation = "timeout", "operation deadline exceeded", context.DeadlineExceeded
	// sql.ErrConnDone and the driver's ErrInvalidConn are what a dedicated
	// sql.Conn reports once an earlier canceled or timed-out query has made the
	// driver discard the connection.
	case errors.Is(cause, driver.ErrBadConn), errors.Is(cause, sql.ErrConnDone), errors.Is(cause, gomysql.ErrInvalidConn), errors.Is(cause, io.EOF), errors.Is(cause, io.ErrUnexpectedEOF), errors.Is(cause, net.ErrClosed), errors.Is(cause, syscall.ECONNRESET), errors.Is(cause, syscall.EPIPE):
		failure.class, failure.reason = "connection_lost", "database connection lost"
	case errors.Is(cause, syscall.ECONNREFUSED):
		failure.class, failure.reason = "connection_refused", "database connection refused"
	default:
		if network, ok := errors.AsType[net.Error](cause); ok {
			failure.class, failure.reason = "network_error", "database network unavailable"
			if network.Timeout() {
				failure.class, failure.reason = "timeout", "database network timeout"
			}
		}
	}
	return failure
}

func newTableOperationError(operation string, cause error, endpointID, schema, table string) error {
	err := newDatabaseOperationError(operation, cause)
	if failure, ok := err.(*databaseOperationError); ok {
		failure.endpointID, failure.schema, failure.table = endpointID, schema, table
	}
	return err
}

func sanitizeSQLState(state string) string {
	if len(state) != 5 {
		return ""
	}
	for _, ch := range state {
		if ch < '0' || ch > '9' && ch < 'A' || ch > 'Z' {
			return ""
		}
	}
	return state
}

func mysqlErrorReason(code uint16) string {
	switch code {
	case 1040:
		return "too many connections"
	case 1044, 1045:
		return "database access denied"
	case 1048, 1364:
		return "required column value missing"
	case 1049:
		return "database does not exist"
	case 1050:
		return "table already exists"
	case 1054:
		return "column does not exist"
	case 1062:
		return "duplicate key"
	case 1064:
		return "sql syntax rejected"
	case 1114:
		return "table storage full"
	case 1142, 1143, 1227:
		return "database privilege missing"
	case 1146:
		return "table does not exist"
	case 1153, 2020:
		return "packet exceeds database limit"
	case 1205:
		return "lock wait timeout"
	case 1213:
		return "transaction deadlock"
	case 1236:
		return "binlog position or replication stream unavailable"
	case 1251, 1524, 2054:
		return "authentication plugin unavailable or unsupported"
	case 1264:
		return "column value out of range"
	case 1265, 1292, 1366:
		return "column value has incompatible type or encoding"
	case 1290:
		return "statement prohibited by server configuration"
	case 1406:
		return "column value too long"
	case 1451, 1452:
		return "foreign key constraint rejected"
	case 1792, 1836:
		return "database is read only"
	case 2006, 2013:
		return "database connection lost"
	case 3819, 4025:
		return "check constraint rejected"
	default:
		return "mysql server rejected operation"
	}
}

// ErrorDetails returns independently owned, non-sensitive failure fields. It is
// also safe for raw driver and replication errors at the worker boundary.
func ErrorDetails(err error) (string, map[string]string) {
	msg, fields := errorDetails(err)
	if fields != nil {
		fields["error_code"] = string(Classify(err))
	}
	return msg, fields
}
func errorDetails(err error) (string, map[string]string) {
	if err == nil {
		return "", nil
	}
	if failure, ok := errors.AsType[*databaseOperationError](err); ok {
		fields := map[string]string{"operation": failure.operation, "error_class": failure.class, "error_type": failure.causeType, "error_reason": failure.reason}
		if failure.endpointID != "" {
			fields["endpoint_id"] = failure.endpointID
		}
		if failure.schema != "" {
			fields["schema"] = failure.schema
		}
		if failure.table != "" {
			fields["table"] = failure.table
		}
		if failure.code != 0 {
			fields["mysql_code"] = strconv.Itoa(int(failure.code))
		}
		if failure.sqlState != "" {
			fields["sql_state"] = failure.sqlState
		}
		return failure.Error(), fields
	}
	if _, ok := errors.AsType[*gomysql.MySQLError](err); ok {
		return ErrorDetails(newDatabaseOperationError("database operation failed", err))
	}
	if _, ok := errors.AsType[*binlogmysql.MyError](err); ok {
		return ErrorDetails(newDatabaseOperationError("binlog operation failed", err))
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return ErrorDetails(newDatabaseOperationError("network operation failed", err))
	}
	// Domain validation failures already use fixed messages and never include
	// query arguments. Keep their actionable text, with a bound on wire size.
	message := err.Error()
	if len(message) > 4096 {
		message = message[:4096]
	}
	class := "pipeline_error"
	if errors.Is(err, context.Canceled) {
		class = "canceled"
	} else if errors.Is(err, context.DeadlineExceeded) {
		class = "timeout"
	}
	return message, map[string]string{"error_class": class, "error_type": fmt.Sprint(reflect.TypeOf(err)), "error_reason": strings.TrimSpace(message)}
}

// IsTransient reports whether err describes a condition that is expected to
// clear without operator action, such as a database restart, a dropped or
// refused connection, a network timeout, a contended lock or a server that is
// read only while it is being switched over. Cancellation and every other
// failure are permanent: retrying them cannot succeed. The classification is
// based on the sanitized error class and MySQL error code, never on message text.
func IsTransient(err error) bool {
	if errors.Is(err, store.ErrOriginPending) || errors.Is(err, errDDLFailed) {
		return false
	}
	if err == nil {
		return false
	}
	failure, ok := errors.AsType[*databaseOperationError](err)
	if !ok {
		failure, ok = errors.AsType[*databaseOperationError](newDatabaseOperationError("database operation failed", err))
		if !ok {
			return false
		}
	}
	switch failure.class {
	case "timeout", "connection_lost", "connection_refused", "network_error":
		return true
	case "mysql_error":
		switch failure.code {
		// 1290 is what a server answers to a write while it is --read-only or
		// --super-read-only, as the primary that is demoted in a failover is,
		// until it is promoted again or the connection goes to the new primary.
		case 1040, 1205, 1213, 1290, 1792, 1836, 2006, 2013:
			return true
		}
	}
	return false
}
