package mysql

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// A watermark holds back even late events whose timestamp falls inside a page
// already being read. The Manager's state transactions serialize the inserts.
// Keep IDs as strings on the wire so JavaScript never rounds a uint64.
type historyBounds struct {
	watermark uint64
	at        time.Time
	id        uint64
}

func (q HistoryQuery) bounds() (historyBounds, error) {
	var b historyBounds
	if q.Watermark != "" {
		value, err := strconv.ParseUint(q.Watermark, 10, 64)
		if err != nil {
			return b, ErrInvalidHistoryQuery
		}
		b.watermark = value
	}
	if q.Cursor == "" {
		return b, nil
	}
	if len(q.Cursor) > 96 {
		return b, ErrInvalidHistoryQuery
	}
	fields := strings.Split(q.Cursor, ":")
	if len(fields) != 4 || fields[0] != q.Kind {
		return b, ErrInvalidHistoryQuery
	}
	maxID, e1 := strconv.ParseUint(fields[1], 10, 64)
	at, e2 := strconv.ParseInt(fields[2], 10, 64)
	id, e3 := strconv.ParseUint(fields[3], 10, 64)
	b.at = time.UnixMicro(at).UTC()
	if e1 != nil || e2 != nil || e3 != nil || b.at.Year() < 1000 || b.at.Year() > 9999 || id == 0 || id > maxID || q.Watermark != "" && b.watermark != maxID {
		return b, ErrInvalidHistoryQuery
	}
	b.id, b.watermark = id, maxID
	return b, nil
}

// Validate checks page and summary options before a request takes a query slot.
func (q HistoryQuery) Validate() error {
	if q.BatchID != "" && (q.Kind != HistoryLogs || !metav1.ValidID(q.BatchID)) ||
		q.ETLStage != "" && (q.Kind != HistoryLogs || q.ETLStage != "all" && !traceStage(q.ETLStage)) {
		return ErrInvalidHistoryQuery
	}
	if historyTables[q.Kind] == "" || q.Limit < 1 || q.Limit > historyMaxLimit || q.Offset < 0 || len(q.Search) > 256 || !q.From.IsZero() && !q.To.IsZero() && q.From.After(q.To) {
		return ErrInvalidHistoryQuery
	}
	if (q.SummaryOnly || q.SkipSummary) && q.Kind != HistoryMetrics || q.SummaryOnly && (q.SkipSummary || q.Cursor != "" || q.Offset != 0 || q.From.IsZero() || q.To.IsZero()) {
		return ErrInvalidHistoryQuery
	}
	_, err := q.bounds()
	return err
}

func historyCursor(kind, watermark string, at time.Time, id uint64) string {
	return fmt.Sprintf("%s:%s:%d:%d", kind, watermark, at.UnixMicro(), id)
}
