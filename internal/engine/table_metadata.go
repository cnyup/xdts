package engine

import (
	"time"

	"xdts.io/mysql/internal/engine/sqlvalue"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// tableMetadata combines an independently owned SQL definition with source event
// construction. Stream position and row-image sequencing remain in the Engine.
type tableMetadata struct{ definition *sqlvalue.Table }

func (m tableMetadata) newRowEvent(pairID, kind, schema, table string, at time.Time) *datav1alpha1.RowEvent {
	return &datav1alpha1.RowEvent{PairId: pairID, Kind: kind, Schema: schema, Table: table,
		Columns: m.definition.Columns(), ColumnKinds: m.definition.Types(),
		Keys: m.definition.Keys(), At: metav1.Timestamp(at)}
}
