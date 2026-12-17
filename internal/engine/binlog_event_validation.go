package engine

import (
	"errors"

	"github.com/go-mysql-org/go-mysql/replication"
)

// validateSourceEvent checks the binlog event before it can advance the checkpoint.
func validateSourceEvent(event *replication.BinlogEvent) error {
	if event == nil || event.Header == nil {
		return errors.New("source binlog event has no header")
	}
	_, compressed := event.Event.(*replication.TransactionPayloadEvent)
	if compressed || event.Header.EventType == replication.TRANSACTION_PAYLOAD_EVENT {
		return errors.New("compressed binlog transactions are unsupported; disable binlog_transaction_compression and run a new full sync before resuming")
	}
	return nil
}
