package mysql

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"xdts.io/mysql/internal/store"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// History kinds accepted by QueryHistory.
const (
	HistoryLogs     = "logs"
	HistoryMetrics  = "metrics"
	HistoryAlarms   = "alarms"
	HistoryCommands = "commands"
	HistoryAudit    = "audit"
)

const (
	historyMaxLimit    = 1000
	historySeriesPoint = 300
)

// HistoryEventBase is the shared shape of the append-only observation history.
// Payload is the public JSON of the record, so queries return it unchanged.
// DedupeKey makes a retried Save idempotent.
type HistoryEventBase struct {
	ID         uint64    `gorm:"primaryKey;autoIncrement"`
	DedupeKey  string    `gorm:"type:varbinary(80);not null;uniqueIndex"`
	At         time.Time `gorm:"precision:6;not null;index"`
	NodeID     string    `gorm:"type:varbinary(80);index"`
	PipelineID string    `gorm:"type:varbinary(80);index"`
	Status     string    `gorm:"type:varchar(32);index"`
	SearchText string    `gorm:"type:longtext"`
	Payload    string    `gorm:"type:longtext;not null"`
}

type historyLogRow struct {
	HistoryEventBase
	BatchID  string `gorm:"type:varbinary(80);index"`
	ETLStage string `gorm:"column:etl_stage;type:varbinary(32);index"`
}

// TableName selects the table that retains node log records.
func (historyLogRow) TableName() string { return "xdts_history_logs" }

type historyAlarmRow struct{ HistoryEventBase }

// TableName selects the table that retains alarm events.
func (historyAlarmRow) TableName() string { return "xdts_history_alarms" }

type historyCommandRow struct{ HistoryEventBase }

// TableName selects the table that retains node commands.
func (historyCommandRow) TableName() string { return "xdts_history_commands" }

type historyAuditRow struct{ HistoryEventBase }

// TableName selects the table that retains audit records.
func (historyAuditRow) TableName() string { return "xdts_history_audit" }

// historyMetricRow keeps the counters as columns so ranges can be aggregated.
type historyMetricRow struct {
	ID          uint64    `gorm:"primaryKey;autoIncrement"`
	DedupeKey   string    `gorm:"type:varbinary(80);not null;uniqueIndex"`
	At          time.Time `gorm:"precision:6;not null;index"`
	NodeID      string    `gorm:"type:varbinary(80);index"`
	PipelineID  string    `gorm:"type:varbinary(80);index"`
	Stage       string    `gorm:"type:varchar(32);index"`
	Selected    int64     `gorm:"not null"`
	Extracted   int64     `gorm:"not null"`
	Transformed int64     `gorm:"not null"`
	Loaded      int64     `gorm:"not null"`
	Failed      int64     `gorm:"not null"`
	Skipped     int64     `gorm:"not null"`
	Bytes       int64     `gorm:"not null"`
	DelayMS     int64     `gorm:"not null"`
	Payload     string    `gorm:"type:longtext;not null"`
}

// TableName selects the table that retains metric samples.
func (historyMetricRow) TableName() string { return "xdts_history_metrics" }

var historyTables = map[string]string{
	HistoryLogs:     "xdts_history_logs",
	HistoryMetrics:  "xdts_history_metrics",
	HistoryAlarms:   "xdts_history_alarms",
	HistoryCommands: "xdts_history_commands",
	HistoryAudit:    "xdts_history_audit",
}

// ErrInvalidHistoryQuery reports a query the repository refuses to run.
var ErrInvalidHistoryQuery = errors.New("invalid history query")

// HistoryQuery selects one page of retained observation records.
type HistoryQuery struct {
	Kind       string
	From, To   time.Time
	NodeID     string
	PipelineID string
	BatchID    string
	ETLStage   string
	// Status is the log level, the alarm "true"/"false" recovered flag, or the command status.
	Status      string
	Search      string
	Limit       int
	Offset      int
	Cursor      string
	Watermark   string
	SummaryOnly bool
	SkipSummary bool
}

// HistoryMetricPoint is the loaded count of one time bucket of one node and
// pipeline stream.
type HistoryMetricPoint struct {
	NodeID     string    `json:"node_id"`
	PipelineID string    `json:"pipeline_id"`
	At         time.Time `json:"at"`
	Loaded     int64     `json:"loaded"`
}

// HistoryMetricSummary is the throughput trend of a metric query range.
type HistoryMetricSummary struct {
	Series []HistoryMetricPoint `json:"series"`
}

// HistoryPage is one page of public JSON records, newest first.
type HistoryPage struct {
	Items      []json.RawMessage     `json:"items"`
	Total      int64                 `json:"total"`
	NextCursor string                `json:"next_cursor,omitempty"`
	Watermark  string                `json:"watermark,omitempty"`
	Summary    *HistoryMetricSummary `json:"summary,omitempty"`
}

// mirrorHistory appends the records inserted by plan to the history tables.
// It runs in the same transaction as the plan, so a record is retained if and
// only if its state change committed.
func (r *Repository) mirrorHistory(tx *gorm.DB, plan rowChangePlan) error {
	for _, table := range plan.tables {
		switch table.model.(type) {
		case *LogRow:
			rows, err := historyRows(table.inserts, func(row *LogRow) (historyLogRow, error) {
				value, err := decodeValue[*telemetryv1alpha1.LogRecord](row, row.ResourceID)
				if err != nil {
					return historyLogRow{}, err
				}
				event, err := newHistoryEvent(row.ResourceID, row.At, value, strings.ToUpper(row.Level), row.Message+" "+flattenFields(row.Fields))
				event.NodeID, event.PipelineID = row.NodeID, row.PipelineID
				log := historyLogRow{HistoryEventBase: event}
				if fields := row.Fields; fields["component"] == "etl" && metav1.ValidID(fields["batch_id"]) && traceStage(fields["stage"]) {
					log.BatchID, log.ETLStage = fields["batch_id"], fields["stage"]
				}
				return log, err
			})
			if err != nil || len(rows) == 0 {
				if err != nil {
					return err
				}
				continue
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 100).Error; err != nil {
				return err
			}
		case *AlarmRow:
			rows, err := historyRows(table.inserts, func(row *AlarmRow) (historyAlarmRow, error) {
				value, err := decodeValue[*telemetryv1alpha1.AlarmEvent](row, row.ResourceID)
				if err != nil {
					return historyAlarmRow{}, err
				}
				event, err := newHistoryEvent(row.ResourceID, row.At, value, strconv.FormatBool(row.Recovered), row.Message)
				event.PipelineID = row.PipelineID
				return historyAlarmRow{event}, err
			})
			if err != nil || len(rows) == 0 {
				if err != nil {
					return err
				}
				continue
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 100).Error; err != nil {
				return err
			}
		case *AuditRow:
			rows, err := historyRows(table.inserts, func(row *AuditRow) (historyAuditRow, error) {
				value, err := decodeValue[*telemetryv1alpha1.AuditRecord](row, row.ResourceID)
				if err != nil {
					return historyAuditRow{}, err
				}
				event, err := newHistoryEvent(row.ResourceID, row.At, value, "", row.Action+" "+row.Resource)
				return historyAuditRow{event}, err
			})
			if err != nil || len(rows) == 0 {
				if err != nil {
					return err
				}
				continue
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 100).Error; err != nil {
				return err
			}
		case *CommandRow:
			// A command changes while it runs, so every write refreshes its row.
			rows, err := historyRows(append(append([]Row{}, table.inserts...), table.updates...), func(row *CommandRow) (historyCommandRow, error) {
				value, err := decodeValue[*runtimev1alpha1.Command](row, row.ResourceID)
				if err != nil {
					return historyCommandRow{}, err
				}
				// The data source configuration holds connection secrets.
				value.SourceConfig = nil
				event, err := newHistoryEvent(row.ResourceID, row.At, value, row.Status, row.Message)
				event.NodeID, event.PipelineID = row.NodeID, row.PipelineID
				return historyCommandRow{event}, err
			})
			if err != nil || len(rows) == 0 {
				if err != nil {
					return err
				}
				continue
			}
			upsert := clause.OnConflict{Columns: []clause.Column{{Name: "dedupe_key"}}, DoUpdates: clause.AssignmentColumns([]string{"status", "search_text", "payload"})}
			if err := tx.Clauses(upsert).CreateInBatches(rows, 100).Error; err != nil {
				return err
			}
		case *MetricRow:
			rows, err := historyRows(table.inserts, newHistoryMetric)
			if err != nil || len(rows) == 0 {
				if err != nil {
					return err
				}
				continue
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 100).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

// QueryHistory reads a page of committed history and, for metrics, the aggregate over the full
// range. A separate connection keeps long queries outside the manager's state transaction.
func (r *Repository) QueryHistory(ctx context.Context, query HistoryQuery) (HistoryPage, error) {
	if err := query.Validate(); err != nil {
		return HistoryPage{}, err
	}
	bounds, _ := query.bounds()
	table := historyTables[query.Kind]
	page := HistoryPage{Items: []json.RawMessage{}}
	err := r.db.WithORM(ctx, func(orm *gorm.DB) error {
		bounded := query.Watermark != "" || query.Cursor != ""
		filtered := func() *gorm.DB {
			db := query.filter(orm.Table(table))
			if bounded {
				db = db.Where("id <= ?", bounds.watermark)
			}
			return db
		}
		if !query.SummaryOnly {
			if bounded {
				if err := filtered().Count(&page.Total).Error; err != nil {
					return err
				}
			} else {
				// Take the upper bound in the count statement so that concurrent
				// inserts cannot change this page or the summary that goes with it.
				var result struct {
					Total  int64
					LastID uint64
				}
				if err := filtered().Select("COUNT(*) AS total, COALESCE(MAX(id),0) AS last_id").Scan(&result).Error; err != nil {
					return err
				}
				page.Total, bounds.watermark, bounded = result.Total, result.LastID, true
			}
			page.Watermark = strconv.FormatUint(bounds.watermark, 10)
			db := filtered()
			if bounds.id != 0 {
				db = db.Where("(at < ? OR (at = ? AND id < ?))", bounds.at, bounds.at, bounds.id)
			} else {
				db = db.Offset(query.Offset)
			}
			var rows []struct {
				ID      uint64
				At      time.Time
				Payload string
			}
			if err := db.Select("id, at, payload").Order("at DESC, id DESC").Limit(query.Limit + 1).Scan(&rows).Error; err != nil {
				return err
			}
			if len(rows) > query.Limit {
				rows = rows[:query.Limit]
				last := rows[len(rows)-1]
				page.NextCursor = historyCursor(query.Kind, page.Watermark, last.At, last.ID)
			}
			page.Items = make([]json.RawMessage, len(rows))
			for i, row := range rows {
				page.Items[i] = json.RawMessage(row.Payload)
			}
		}
		if query.Kind != HistoryMetrics || query.SkipSummary {
			return nil
		}
		summary, err := query.summarizeMetrics(filtered)
		page.Summary = summary
		return err
	})
	if err != nil {
		if errors.Is(err, store.ErrOwnershipLost) {
			return HistoryPage{}, store.ErrOwnershipLost
		}
		return HistoryPage{}, errors.New("query history failed")
	}
	return page, nil
}

// prunableHistory is the history that only records what happened: nothing looks a row of it up. The
// commands are what answers a late acknowledgement of a command that left the snapshot, and the audit
// records are the trail of who did what, so neither is ever pruned.
var prunableHistory = map[string]bool{HistoryLogs: true, HistoryMetrics: true, HistoryAlarms: true}

// PruneHistory removes up to limit expired records, oldest first, outside the owner
// transaction. Only explicitly prunable history kinds are allowed. A derived table lets MySQL
// limit the selection before deleting from the same table.
func (r *Repository) PruneHistory(ctx context.Context, kind string, before time.Time, limit int) (int64, error) {
	table := historyTables[kind]
	if table == "" || !prunableHistory[kind] || limit < 1 || before.IsZero() {
		return 0, ErrInvalidHistoryQuery
	}
	var deleted int64
	err := r.db.WithORM(ctx, func(orm *gorm.DB) error {
		result := orm.Exec("DELETE FROM "+table+" WHERE id IN (SELECT id FROM (SELECT id FROM "+table+" WHERE at < ? ORDER BY at LIMIT ?) AS pruned)", before.UTC(), limit)
		deleted = result.RowsAffected
		return result.Error
	})
	if err != nil {
		if errors.Is(err, store.ErrOwnershipLost) {
			return 0, store.ErrOwnershipLost
		}
		return 0, errors.New("prune history failed")
	}
	return deleted, nil
}

// HistoricalCommand retrieves a terminal command's durable ownership record
// after it has left the live snapshot. It participates in the owner's transaction.
func (r *Repository) HistoricalCommand(ctx context.Context, id string) (*runtimev1alpha1.Command, error) {
	if r.active != nil {
		return r.active.HistoricalCommand(ctx, id)
	}
	var row historyCommandRow
	err := r.withORM(ctx, func(tx *gorm.DB) error { return tx.Where("dedupe_key = ?", id).First(&row).Error })
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("read command history failed")
	}
	var command runtimev1alpha1.Command
	if json.Unmarshal([]byte(row.Payload), &command) != nil || command.Id != id {
		return nil, errors.New("invalid historical command")
	}
	return &command, nil
}

func (query HistoryQuery) summarizeMetrics(filtered func() *gorm.DB) (*HistoryMetricSummary, error) {
	summary := &HistoryMetricSummary{Series: []HistoryMetricPoint{}}
	if query.From.IsZero() || query.To.IsZero() {
		return summary, nil
	}
	bucket := (query.To.Unix()-query.From.Unix())/historySeriesPoint + 1
	type point struct {
		Bucket     int64
		NodeID     string
		PipelineID string
		Loaded     int64
	}
	var points []point
	// Only the load stage carries the delivered row count shown on the chart.
	err := filtered().Where("stage IN ('', 'LOAD')").
		Select("(TIMESTAMPDIFF(SECOND, ?, at) DIV ?) * ? AS bucket, node_id, pipeline_id, CAST(SUM(loaded) AS SIGNED) AS loaded", query.From.UTC(), bucket, bucket).
		Group("bucket, node_id, pipeline_id").Order("bucket, node_id, pipeline_id").Scan(&points).Error
	if err != nil {
		return nil, err
	}
	for _, p := range points {
		summary.Series = append(summary.Series, HistoryMetricPoint{NodeID: p.NodeID, PipelineID: p.PipelineID, At: time.Unix(query.From.Unix()+p.Bucket, int64(query.From.Nanosecond())).UTC(), Loaded: p.Loaded})
	}
	return summary, nil
}

// HistoryLag reports a bounded count of expired records. Capped means Expired
// is a lower bound, so measuring a backlog cannot itself require a full scan.
type HistoryLag struct {
	Oldest  time.Time
	Expired int64
	Capped  bool
}

// HistoryLag counts expired history rows up to the specified budget.
func (r *Repository) HistoryLag(ctx context.Context, kind string, before time.Time, budget int) (HistoryLag, error) {
	table := historyTables[kind]
	if !prunableHistory[kind] || before.IsZero() || budget < 1 || budget > 100000 {
		return HistoryLag{}, ErrInvalidHistoryQuery
	}
	var lag HistoryLag
	err := r.db.WithORM(ctx, func(orm *gorm.DB) error {
		var first struct{ At time.Time }
		if err := orm.Table(table).Select("at").Order("at").Limit(1).Scan(&first).Error; err != nil {
			return err
		}
		lag.Oldest = first.At.UTC()
		if lag.Oldest.IsZero() || !lag.Oldest.Before(before) {
			return nil
		}
		rows := orm.Table(table).Select("id").Where("at < ?", before.UTC()).Limit(budget + 1)
		if err := orm.Table("(?) AS expired", rows).Count(&lag.Expired).Error; err != nil {
			return err
		}
		if lag.Expired > int64(budget) {
			lag.Expired = int64(budget)
			lag.Capped = true
		}
		return nil
	})
	if err != nil {
		return HistoryLag{}, errors.New("read history backlog failed")
	}
	return lag, nil
}

func (query HistoryQuery) filter(db *gorm.DB) *gorm.DB {
	if !query.From.IsZero() {
		db = db.Where("at >= ?", query.From.UTC())
	}
	if !query.To.IsZero() {
		db = db.Where("at <= ?", query.To.UTC())
	}
	if query.NodeID != "" {
		db = db.Where("node_id = ?", query.NodeID)
	}
	if query.PipelineID != "" {
		db = db.Where("pipeline_id = ?", query.PipelineID)
	}
	if query.BatchID != "" {
		db = db.Where("batch_id = ?", query.BatchID)
	}
	if query.ETLStage == "all" {
		db = db.Where("etl_stage <> ?", "")
	} else if query.ETLStage != "" {
		db = db.Where("etl_stage = ?", query.ETLStage)
	}
	if query.Status != "" {
		column := "status"
		if query.Kind == HistoryMetrics {
			column = "stage"
		}
		status := query.Status
		if query.Kind == HistoryLogs || query.Kind == HistoryMetrics {
			status = strings.ToUpper(status)
		}
		db = db.Where(column+" = ?", status)
	}
	if query.Search != "" && query.Kind != HistoryMetrics {
		db = db.Where("search_text LIKE ?", "%"+escapeLike(query.Search)+"%")
	}
	return db
}

// Keep free-form logs out of batch traces, including oversized field values
// that would otherwise prevent the entire report batch from being stored.
func traceStage(stage string) bool {
	switch stage {
	case "extract", "transform", "load", "checkpoint", "transform_journal", "load_journal", "dispatch":
		return true
	}
	return false
}

// historyModels lists the history tables created next to the domain tables.
// They are outside the row registry, so loading and diffing never see them.
func historyModels() []any {
	return []any{&historyLogRow{}, &historyAlarmRow{}, &historyCommandRow{}, &historyAuditRow{}, &historyMetricRow{}}
}

func historyRows[S Row, D any](source []Row, build func(S) (D, error)) ([]D, error) {
	rows := make([]D, 0, len(source))
	for _, row := range source {
		typed, ok := row.(S)
		if !ok {
			return nil, errors.New("unexpected history source row")
		}
		value, err := build(typed)
		if err != nil {
			return nil, errors.New("encode history record failed")
		}
		rows = append(rows, value)
	}
	return rows, nil
}

func newHistoryEvent(key string, at *time.Time, value any, status, search string) (HistoryEventBase, error) {
	if key == "" || len(key) > 80 || at == nil {
		return HistoryEventBase{}, errors.New("history record needs an id and a time")
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return HistoryEventBase{}, err
	}
	return HistoryEventBase{DedupeKey: key, At: at.UTC(), Status: status, SearchText: search, Payload: string(payload)}, nil
}

func newHistoryMetric(row *MetricRow) (historyMetricRow, error) {
	if row.At == nil {
		return historyMetricRow{}, errors.New("history metric needs a time")
	}
	value, err := decodeValue[*telemetryv1alpha1.Metric](row, "")
	if err != nil {
		return historyMetricRow{}, err
	}
	// Per-table detail and cumulative counters stay in the live snapshot only.
	value.Tables, value.Cumulative = nil, nil
	payload, err := json.Marshal(value)
	if err != nil {
		return historyMetricRow{}, err
	}
	stage := strings.ToUpper(row.Stage)
	// The key is stable across the live window's occurrence renumbering.
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%s\x00%d\x00%d\x00%d", row.NodeID, row.PipelineID, stage, row.CounterEpoch, row.CounterSequence, row.At.UnixMicro(), row.AtNanosecond))
	return historyMetricRow{
		DedupeKey: hex.EncodeToString(sum[:]), At: row.At.UTC(), NodeID: row.NodeID, PipelineID: row.PipelineID, Stage: stage,
		Selected: row.Selected, Extracted: row.Extracted, Transformed: row.Transformed, Loaded: row.Loaded, Failed: row.Failed,
		Skipped: row.Skipped, Bytes: row.Bytes, DelayMS: row.DelayMS, Payload: string(payload),
	}, nil
}

func flattenFields(fields map[string]string) string {
	var builder strings.Builder
	for key, value := range fields {
		builder.WriteString(key)
		builder.WriteByte('=')
		builder.WriteString(value)
		builder.WriteByte(' ')
	}
	return builder.String()
}

// escapeLike makes user text match literally inside LIKE.
func escapeLike(text string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(text)
}
