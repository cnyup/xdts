package p2p

import (
	"time"

	"gorm.io/gorm"
)

const (
	// sweepBatch limits how many receipts a single transaction removes.
	sweepBatch = 4096
	// inboxReceiptWindow is how many of the newest receipts of accepted deliveries a node keeps.
	// A receipt only has to outlive the redelivery of its message, which comes from a sender whose
	// acknowledgement was lost, so a window of this size covers many hours of the busiest queue.
	inboxReceiptWindow = 1 << 20
	// inboxSweepEvery is how many accepted deliveries pass between two sweeps of the receipts.
	inboxSweepEvery = 256
	// Shared Nodes keep a retry window measured by their storage server, including across promotion.
	sharedInboxReceiptAge = 7 * 24 * time.Hour
	// reportReceiptWindow is how many receipts of reports the node keeps behind the prefix that
	// a Manager has confirmed. A receipt only has to outlive the window between the handoff to the
	// spool and the removal of the report from the runtime outbox, and the reports that are not
	// confirmed yet keep theirs whatever their number.
	reportReceiptWindow = 1 << 20
)

// sweepInboxReceipts keeps the receipts of the newest accepted deliveries, as many as the window of
// the inbox. It runs in the transaction that accepts one, for every inboxSweepEvery-th delivery. The
// table has no column to order by, and its rows are numbered in the order that they were stored in,
// which only SQLite does: a Manager keeps its inbox in MySQL, and the receipts of that one are not swept.
func (i *inbox) sweepInboxReceipts(tx *gorm.DB) error {
	if tx.Dialector.Name() != "sqlite" || i.accepted.Add(1)%inboxSweepEvery != 0 {
		return nil
	}
	var newest int64
	if err := tx.Model(&inboxReceiptRow{}).Select("COALESCE(MAX(rowid), 0)").Scan(&newest).Error; err != nil {
		return err
	}
	if newest <= inboxReceiptWindow {
		return nil
	}
	return sweepReceipts(tx, "xdts_p2p_inbox_receipt", "rowid", "rowid", "rowid <= ?", newest-inboxReceiptWindow)
}

func sweepSharedInboxReceipts(tx *gorm.DB, now int64) error {
	const table = "xdts_p2p_inbox_receipt"
	// Existing receipts with an unknown acceptance time get a full retry window from the time
	// they are first encountered. Both operations use the acceptance index and a bounded page.
	if err := tx.Exec(`UPDATE `+table+` SET accepted_at = ? WHERE id IN (
		SELECT id FROM (SELECT id FROM `+table+` WHERE accepted_at = 0 ORDER BY id LIMIT ?) AS legacy
	)`, now, sweepBatch).Error; err != nil {
		return err
	}
	return sweepReceipts(tx, table, "id", "accepted_at, id", "accepted_at > 0 AND accepted_at < ?", now-sharedInboxReceiptAge.Milliseconds())
}

// sweepReportReceipts keeps the receipts of the reports that a Manager has not confirmed, and those
// of the newest ones that it has, through the sequence confirmed.
func (b *Bus) sweepReportReceipts(tx *gorm.DB, confirmed uint64) error {
	if confirmed <= reportReceiptWindow {
		return nil
	}
	return sweepReceipts(tx, "xdts_p2p_report_receipt", "id", "sequence", "sequence <= ?", confirmed-reportReceiptWindow)
}

// sweepReceipts deletes at most sweepBatch rows of table that match condition, the ones that come
// first in order, or any of them when there is no order: a table that has no index to read them in
// order by would have to be sorted whole for each slice. The rows are named through a derived table:
// MySQL does not take a limit in the subquery of a delete, nor a subquery on the table that is deleted
// from, and SQLite takes both forms.
func sweepReceipts(tx *gorm.DB, table, key, order, condition string, args ...any) error {
	if order != "" {
		order = " ORDER BY " + order
	}
	query := "DELETE FROM " + table + " WHERE " + key + " IN (SELECT " + key + " FROM (SELECT " + key + " FROM " + table + " WHERE " + condition + order + " LIMIT ?) AS swept)"
	return tx.Exec(query, append(args[:len(args):len(args)], sweepBatch)...).Error
}
