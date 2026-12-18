package engine

import (
	"errors"
	"strings"

	"xdts.io/mysql/internal/store"
)

// ErrorCode identifies a stable pipeline failure category.
type ErrorCode string

const (
	CodeLockTimeout ErrorCode = "LOCK_TIMEOUT"
	CodeDeadlock    ErrorCode = "DEADLOCK"
	CodeNetwork     ErrorCode = "NETWORK"
	CodeConflict    ErrorCode = "UNIQUE_CONFLICT"
	CodeDDL         ErrorCode = "DDL_FAILED"
	CodeSchema      ErrorCode = "SCHEMA_CONFLICT"
	CodePermission  ErrorCode = "PERMISSION_DENIED"
	CodeTruncation  ErrorCode = "DATA_TRUNCATION"
	CodeCharset     ErrorCode = "CHARSET_CONVERSION"
	CodeConstraint  ErrorCode = "TARGET_CONSTRAINT"
	CodeUnknown     ErrorCode = "PIPELINE_ERROR"
)

// Classify maps an engine or database error to its reporting code. Nil maps to an empty code.
func Classify(err error) ErrorCode {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, store.ErrOriginPending):
		return "LOOP_COMMIT_UNKNOWN"
	case errors.Is(err, errLoopUnavailable), errors.Is(err, store.ErrOriginUnavailable):
		return "LOOP_CONTROL_UNAVAILABLE"
	case errors.Is(err, store.ErrPendingFull):
		return "PENDING_OVERFLOW"
	case errors.Is(err, errPartialJSON):
		return "PARTIAL_JSON_INVALID"
	case errors.Is(err, errSegmentBaseLost):
		return "BINLOG_PURGED"
	case errors.Is(err, errDDLFailed):
		return CodeDDL
	}
	for _, prefix := range []string{"BINLOG_PURGED", "SOURCE_GTID_GAP", "SNAPSHOT_EXPIRED", "TARGET_WARNING", "NO_PRIMARY_KEY", "CONFLICT_UNRESOLVED", "LOOP_CONTROL_UNAVAILABLE"} {
		if strings.HasPrefix(err.Error(), prefix+":") {
			return ErrorCode(prefix)
		}
	}
	failure, ok := errors.AsType[*databaseOperationError](err)
	if !ok {
		failure, _ = errors.AsType[*databaseOperationError](newDatabaseOperationError("database operation failed", err))
	}
	if failure == nil {
		return CodeUnknown
	}
	switch failure.code {
	case 1213:
		return CodeDeadlock
	case 1205:
		return CodeLockTimeout
	case 1062:
		return CodeConflict
	case 1044, 1045, 1142, 1143, 1227:
		return CodePermission
	case 1049, 1050, 1054, 1060, 1061, 1136, 1146:
		return CodeSchema
	case 1366, 1300, 1267:
		return CodeCharset
	case 1264, 1265, 1292, 1406:
		return CodeTruncation
	case 1048, 1364, 1451, 1452, 3819, 4025:
		return CodeConstraint
	case 1236:
		return "BINLOG_UNAVAILABLE"
	}
	if IsTransient(failure) {
		return CodeNetwork
	}
	return CodeUnknown
}
