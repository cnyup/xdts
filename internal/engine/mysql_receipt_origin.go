package engine

import (
	"encoding/json"
	"errors"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

const loadReceiptTable = "xdts_load_receipt"

// receiptOrigin describes the transaction before this endpoint was appended.
// It is part of the receipt INSERT, so the replica stream can read it even
// when the loader never received the COMMIT response.
type receiptOrigin struct {
	Transaction string   `json:"transaction"`
	Visited     []string `json:"visited"`
}

var (
	errReceiptOrigin          = errors.New("invalid atomic receipt origin in source binlog")
	errMultipleReceiptOrigins = errors.New("multiple receipt origins in one binlog transaction")
)

func (o receiptOrigin) validFor(endpoint string) bool {
	if !metav1.ValidID(o.Transaction) || len(o.Visited) == 0 || len(o.Visited) > maxRouteLength {
		return false
	}
	seen := make(map[string]struct{}, len(o.Visited))
	for _, id := range o.Visited {
		if !metav1.ValidID(id) || id == endpoint {
			return false
		}
		if _, duplicate := seen[id]; duplicate {
			return false
		}
		seen[id] = struct{}{}
	}
	return true
}

func isReceiptInsert(event replication.EventType) bool {
	switch event {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		return true
	default:
		return false
	}
}

func decodeReceiptOrigin(rows *replication.RowsEvent, endpoint string) (*receiptOrigin, error) {
	types := rows.Table.ColumnType
	variant := func(kind byte) bool { return kind == mysql.MYSQL_TYPE_VARCHAR || kind == mysql.MYSQL_TYPE_VAR_STRING }
	if rows.ColumnCount != 4 || len(types) != 4 || !variant(types[0]) || !variant(types[1]) ||
		types[2] != mysql.MYSQL_TYPE_JSON || types[3] != mysql.MYSQL_TYPE_JSON || len(rows.Rows) != 1 || len(rows.Rows[0]) != 4 {
		return nil, errReceiptOrigin
	}
	var payload []byte
	switch value := rows.Rows[0][3].(type) {
	case string:
		payload = []byte(value)
	case []byte:
		payload = value
	}
	// Allow the JSON envelope, the root ID and the maximum route of 80-byte IDs.
	const maxPayload = maxRouteLength*84 + 128
	var origin receiptOrigin
	if len(payload) > maxPayload || json.Unmarshal(payload, &origin) != nil || !origin.validFor(endpoint) {
		return nil, errReceiptOrigin
	}
	return &origin, nil
}
