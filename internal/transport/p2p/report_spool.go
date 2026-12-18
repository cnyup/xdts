package p2p

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"gorm.io/gorm"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// reportSpoolLimit bounds the estimated bytes of unconfirmed reports.
	reportSpoolLimit int64 = 1 << 30
	// reportRowOverhead is what a report costs beside its body: the other columns of its row, the
	// entries of the indexes of the table, and its receipt. A report that carries 239 bytes occupies
	// 759 in the database, which is 520 beside the body.
	reportRowOverhead = 512
	// reportPageShareMax bounds what a report costs for the room that SQLite leaves unused in its
	// pages. That grows with the body, as a page holds fewer of them: a body of 691 bytes occupies 1375
	// with its row, 3191 occupy 4453. It is counted as a quarter of the body, and no more than this.
	reportPageShareMax = 2048
	// Bound each read and transaction to keep the database responsive during eviction.
	reportDropPage        = 256
	reportDropsPerHandoff = 4096
	// reportDropNoteInterval is the least time between two lines that say that reports were dropped.
	reportDropNoteInterval = time.Minute
	// Stop counting at startup when the budget expires and estimate the remaining bytes.
	reportSpoolCountBudget = 30 * time.Second
	// Check the deadline between chunks to bound the time spent in a SQLite query.
	reportCountChunk = 4096
	// reportCostSQL is reportCost for the body of a row of the spool, with reportRowOverhead and
	// reportPageShareMax for its two arguments.
	reportCostSQL = "LENGTH(body) + ? + MIN(LENGTH(body) / 4, ?)"
)

// reportDrops counts discarded reports and their estimated storage cost.
type reportDrops struct {
	count int
	bytes int64
}

// startReportSpool verifies stream ownership and refreshes storage usage within a time budget.
func (box *inbox) startReportSpool(ctx context.Context, nodeID string) error {
	initialize := prepareReportStream
	if box.initialize != nil {
		if err := box.initialize(ctx, func(db *gorm.DB) error {
			return db.Set("gorm:table_options", "ENGINE=InnoDB").AutoMigrate(&reportRow{}, &reportStreamRow{}, &reportReceiptRow{})
		}); err != nil {
			return err
		}
		initialize = initializeReportStream
	}
	if err := box.db.Transaction(ctx, func(tx *gorm.DB) error { return initialize(tx, nodeID) }); err != nil {
		return err
	}
	return box.countReportSpoolWithin(reportSpoolCountBudget)
}

// countReportSpoolWithin counts the spool, and when that takes longer than the budget, or fails,
// takes for its size what the database occupies. That is more than what the reports cost, so the spool
// drops sooner and no later than it should, until the next start counts what is left; it is still
// better than a node that does not start, or one whose spool is not kept to its limit.
func (box *inbox) countReportSpoolWithin(budget time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	err := box.db.Transaction(ctx, countReportSpool)
	if err == nil {
		return nil
	}
	estimating, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	var estimate int64
	if estimateErr := box.db.Transaction(estimating, func(tx *gorm.DB) error {
		var err error
		if estimate, err = usedDatabaseBytes(tx); err != nil {
			return err
		}
		return tx.Model(&reportStreamRow{}).Where("id = ?", 1).Update("bytes", estimate).Error
	}); estimateErr != nil {
		return errors.Join(err, estimateErr)
	}
	slog.Warn("node report spool estimated by the size of its database", slog.Int64("bytes", estimate), slog.Any("error", err))
	return nil
}

// keepReportSpool adds what a handoff stored to the size of the spool, and drops reports while the
// spool costs more than its limit, the ones that a Manager misses least first. It runs in the
// transaction of the handoff, so the spool is never seen over its limit by more than the slice
// that one handoff may drop, and a handoff that fails leaves the size as it was.
func (b *Bus) keepReportSpool(tx *gorm.DB, added int64) (reportDrops, error) {
	var stream reportStreamRow
	if err := tx.First(&stream, "id = ?", 1).Error; err != nil {
		return reportDrops{}, err
	}
	held, limit := stream.Bytes+added, reportSpoolLimit
	var drops reportDrops
	for _, class := range reportDropOrder() {
		for held > limit && drops.count < reportDropsPerHandoff {
			dropped, err := dropReports(tx, class, held-limit, min(reportDropPage, reportDropsPerHandoff-drops.count))
			if err != nil {
				return reportDrops{}, err
			}
			if dropped.count == 0 {
				break
			}
			held -= dropped.bytes
			drops.count += dropped.count
			drops.bytes += dropped.bytes
		}
	}
	if err := tx.Model(&stream).Update("bytes", held).Error; err != nil {
		return reportDrops{}, err
	}
	return drops, nil
}

// reportDropNotes says that reports were dropped, once in a while: a spool that is full drops
// reports with every handoff, and the line that says so must not be as many as the handoffs. What
// was dropped since the last line goes into the next one.
type reportDropNotes struct {
	lock    sync.Mutex
	pending reportDrops
	notedAt time.Time
}

// note adds what a handoff dropped to what is waiting to be told, and tells it unless it told
// something less than reportDropNoteInterval ago. The line stays on the node: reported, it would
// be one more report for a spool that is over its limit.
func (n *reportDropNotes) note(now time.Time, drops reportDrops, limit int64) {
	n.lock.Lock()
	n.pending.count += drops.count
	n.pending.bytes += drops.bytes
	pending := n.pending
	if pending.count == 0 || now.Sub(n.notedAt) < reportDropNoteInterval {
		n.lock.Unlock()
		return
	}
	n.pending, n.notedAt = reportDrops{}, now
	n.lock.Unlock()
	slog.Warn("node reports dropped", slog.Int("count", pending.count), slog.Int64("bytes", pending.bytes), slog.Int64("limit", limit))
}

// reportCost estimates the bytes for a queued report, its indexes, receipt and unused page
// space.
func reportCost(size int) int64 {
	return int64(size) + reportRowOverhead + min(int64(size)/4, reportPageShareMax)
}

// reportDropOrder lists eviction candidates in priority order. Command and configuration
// acknowledgments are never evicted.
func reportDropOrder() []string {
	return []string{
		runtimev1alpha1.KindLog,
		runtimev1alpha1.KindMetrics,
		runtimev1alpha1.KindHeartbeat,
		runtimev1alpha1.KindHello,
		runtimev1alpha1.KindStatus,
	}
}

// reportsCost sums the estimated storage cost of matching reports.
func reportsCost(tx *gorm.DB, condition string, args ...any) (int64, error) {
	var cost int64
	err := tx.Model(&reportRow{}).Select("COALESCE(SUM("+reportCostExpression(tx)+"), 0)", reportRowOverhead, reportPageShareMax).Where(condition, args...).Scan(&cost).Error
	return cost, err
}

func reportCostExpression(tx *gorm.DB) string {
	if tx.Dialector.Name() == "mysql" {
		return "LENGTH(body) + ? + LEAST(LENGTH(body) DIV 4, ?)"
	}
	return reportCostSQL
}

// countReportSpool brings the size that the stream keeps of the spool in line with the reports
// that the spool holds.
func countReportSpool(tx *gorm.DB) error {
	return countReportSpoolBy(tx, reportCountChunk)
}

// countReportSpoolBy counts the spool chunk reports at a time, the oldest first, each chunk after the
// last sequence of the one before. A statement that is running does not stop in good time when
// the context of its transaction ends, a statement that has not started does not start: a spool counted
// by one statement is counted for as long as that takes, past the budget, and counted in chunks it
// overruns the budget by one of them.
func countReportSpoolBy(tx *gorm.DB, chunk int) error {
	var cost int64
	var after uint64
	for {
		var read struct {
			Cost         int64
			LastSequence uint64
			Reports      int
		}
		query := "SELECT COALESCE(SUM(cost), 0) AS cost, COALESCE(MAX(sequence), 0) AS last_sequence, COUNT(*) AS reports FROM " +
			"(SELECT sequence, " + reportCostExpression(tx) + " AS cost FROM " + (reportRow{}).TableName() + " WHERE sequence > ? ORDER BY sequence LIMIT ?) AS spool_page"
		if err := tx.Raw(query, reportRowOverhead, reportPageShareMax, after, chunk).Scan(&read).Error; err != nil {
			return err
		}
		cost += read.Cost
		after = read.LastSequence
		if read.Reports < chunk {
			break
		}
	}
	return tx.Model(&reportStreamRow{}).Where("id = ?", 1).Update("bytes", cost).Error
}

// usedDatabaseBytes estimates the size occupied by the runtime database.
func usedDatabaseBytes(tx *gorm.DB) (int64, error) {
	if tx.Dialector.Name() == "mysql" {
		var size int64
		err := tx.Raw("SELECT COALESCE(SUM(DATA_LENGTH+INDEX_LENGTH), 0) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()").Scan(&size).Error
		return size, err
	}
	var pages, free, size int64
	for pragma, into := range map[string]*int64{"page_count": &pages, "freelist_count": &free, "page_size": &size} {
		if err := tx.Raw("PRAGMA " + pragma).Scan(into).Error; err != nil {
			return 0, err
		}
	}
	return (pages - free) * size, nil
}

// dropReports drops the oldest reports of one class, as many as it takes to free need, and no more
// than limit of them. Their receipts go with them: a receipt keeps a report that a Manager
// confirmed from being accepted a second time, and a report that was dropped was never sent, so a
// second handoff of it only brings it back to be dropped again.
func dropReports(tx *gorm.DB, class string, need int64, limit int) (reportDrops, error) {
	var oldest []struct {
		Sequence uint64
		Size     int64
	}
	if err := tx.Model(&reportRow{}).Where("class = ?", class).Select("sequence, LENGTH(body) AS size").Order("sequence").Limit(limit).Scan(&oldest).Error; err != nil {
		return reportDrops{}, err
	}
	var drops reportDrops
	var sequences []uint64
	for _, row := range oldest {
		if drops.bytes >= need {
			break
		}
		sequences = append(sequences, row.Sequence)
		drops.count++
		drops.bytes += reportCost(int(row.Size))
	}
	if len(sequences) == 0 {
		return reportDrops{}, nil
	}
	if err := tx.Where("sequence IN ?", sequences).Delete(&reportRow{}).Error; err != nil {
		return reportDrops{}, err
	}
	if err := tx.Where("sequence IN ?", sequences).Delete(&reportReceiptRow{}).Error; err != nil {
		return reportDrops{}, err
	}
	return drops, nil
}
