package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// RunSource holds the source lease and emits binlog batches from the start position.
func (e *Engine) RunSource(ctx context.Context, start *corev1alpha1.Position, emit func(*datav1alpha1.DataBatch) error) error {
	return e.RunSourceWithPending(ctx, start, &datav1alpha1.DataBatch{}, func(_ context.Context, batch *datav1alpha1.DataBatch) error { return emit(batch) })
}

func (e *Engine) runSource(ctx context.Context, start *corev1alpha1.Position, bound *replayWindow, emit func(*datav1alpha1.DataBatch) error) error {
	start = iproto.CloneMessage(start)
	if len(e.config.Pairs) == 0 {
		return errors.New("pipeline has no pairs")
	}
	source := iproto.CloneMessage(e.config.Pairs[0].Source)
	for _, pair := range e.config.Pairs {
		if pair.Source.Id != source.Id {
			return errors.New("mysql selector requires one source database")
		}
	}
	db, err := e.databases.Open(source)
	if err != nil {
		return err
	}
	var format, image string
	if err = db.QueryRowContext(ctx, "SELECT @@binlog_format, @@binlog_row_image").Scan(&format, &image); err != nil {
		return newDatabaseOperationError("cannot inspect source binlog configuration", err)
	}
	if format != "ROW" {
		return errors.New("source binlog_format must be ROW")
	}
	if image != "FULL" && (strings.EqualFold(e.config.Channel.SyncMode, "ROW") || strings.EqualFold(e.config.Channel.SyncConsistency, "MEDIA")) {
		return errors.New("ROW and MEDIA require source binlog_row_image FULL")
	}
	if e.config.LoopProtected {
		var enabled string
		if err = db.QueryRowContext(ctx, "SELECT @@global.gtid_mode").Scan(&enabled); err != nil || enabled != "ON" {
			return errLoopUnavailable
		}
	}
	if start.Gtid != "" {
		var continuous, retained bool
		if err = db.QueryRowContext(ctx, "SELECT GTID_SUBSET(?,@@global.gtid_executed),GTID_SUBSET(@@global.gtid_purged,?)", start.Gtid, start.Gtid).Scan(&continuous, &retained); err != nil {
			return newDatabaseOperationError("source continuity check failed", err)
		}
		if !continuous {
			return errors.New("SOURCE_GTID_GAP: source lacks committed transactions")
		}
		if !retained {
			return errors.New("BINLOG_PURGED: repeat full sync before resuming")
		}
	}
	if bound != nil {
		var reachable bool
		if err = db.QueryRowContext(ctx, "SELECT GTID_SUBSET(?,@@global.gtid_executed)", bound.high.String()).Scan(&reachable); err != nil {
			return newDatabaseOperationError("cannot check full sync replay high water mark", err)
		}
		if !reachable {
			return permanentError("SOURCE_GTID_GAP: source lacks the recorded full sync high water mark")
		}
	}
	if e.replayHigh != "" && image != "FULL" {
		return permanentError(errReplayWindowImage.Error())
	}
	if start.File == "" && start.Gtid == "" {
		start, err = e.CurrentPosition(ctx)
		if err != nil {
			return err
		}
	}

	serverID := e.config.Pipeline.Parameters.ServerId
	if serverID == 0 {
		return errors.New("mysql replication server id must be configured")
	}
	if bound == nil {
		initialID := sha256.Sum256([]byte(e.config.Pipeline.Id + "/initial/" + start.File + "/" + strconv.FormatUint(uint64(start.Offset), 10) + "/" + start.Gtid))
		if err = emit(&datav1alpha1.DataBatch{Id: hex.EncodeToString(initialID[:]), PipelineId: e.config.Pipeline.Id, Position: start, At: metav1.Timestamp(time.Now().UTC())}); err != nil {
			return err
		}
	}
	syncCfg, err := newBinlogSyncerConfig(source, serverID)
	if err != nil {
		return err
	}
	syncer := replication.NewBinlogSyncer(syncCfg)
	defer syncer.Close()
	var stream *replication.BinlogStreamer
	if start.Gtid != "" {
		set, parseErr := mysql.ParseGTIDSet("mysql", start.Gtid)
		if parseErr != nil {
			return errors.New("invalid source gtid")
		}
		stream, err = syncer.StartSyncGTID(set)
	} else {
		stream, err = syncer.StartSync(mysql.Position{Name: start.File, Pos: start.Offset})
	}
	if err != nil {
		return newDatabaseOperationError("source binlog subscription failed", err)
	}
	err = e.readBinlog(ctx, source, start, stream, bound, emit)
	if errors.Is(err, errBinlogBoundReached) {
		return nil
	}
	return err
}

// idleCheckpointInterval bounds the delay for position-only batches. Coalescing these commits
// reduces journal and report traffic without delaying row batches.
const idleCheckpointInterval = 5 * time.Second

var errBinlogBoundReached = errors.New("bounded binlog position reached")

type binlogEventReader interface {
	GetEvent(context.Context) (*replication.BinlogEvent, error)
}

// readBinlog groups committed source transactions into batches.
func (e *Engine) readBinlog(ctx context.Context, source *corev1alpha1.DataSource, start *corev1alpha1.Position, stream binlogEventReader, bound *replayWindow, emit func(*datav1alpha1.DataBatch) error) error {
	replay, err := newReplayWindow(e.replayHigh, start.Gtid)
	if err != nil {
		return err
	}
	media := strings.EqualFold(e.config.Channel.SyncConsistency, "MEDIA")
	position := iproto.CloneMessage(start)
	events := make([]*datav1alpha1.RowEvent, 0, 128)
	transactionBytes := 0
	// transactionStart is where the open transaction began, if it began with a BEGIN.
	var transactionStart *corev1alpha1.Position
	var transactionGTID string
	var transactionOrigin *receiptOrigin
	receiptSchema := source.GetProperties()[database.AtomicReceiptSchemaProperty]
	var commitTime time.Time
	metadata := make(map[string]tableMetadata)

	lastCheckpoint := time.Now()
	var pendingCheckpoint = &corev1alpha1.Position{}
	checkpointPending := false
	inTransaction := false
	committed := make([]*datav1alpha1.RowEvent, 0, 128)
	committedBytes := 0
	var transactionSkipped, committedSkipped int64
	var committedAt time.Time
	batchSize := int(max(e.config.Pipeline.Parameters.BatchSize, 1))
	batchInterval := time.Duration(e.config.Pipeline.Parameters.PollIntervalMs) * time.Millisecond
	if batchInterval <= 0 {
		batchInterval = 100 * time.Millisecond
	}
	batchInterval = max(10*time.Millisecond, min(batchInterval, time.Second))
	emitBatch := func(atPosition *corev1alpha1.Position, selected []*datav1alpha1.RowEvent, at time.Time) error {
		idBytes := sha256.Sum256([]byte(e.config.Pipeline.Id + "/" + atPosition.File + "/" + strconv.FormatUint(uint64(atPosition.Offset), 10) + "/" + atPosition.Gtid))
		if err := emit(&datav1alpha1.DataBatch{EnqueuedAt: metav1.Timestamp(time.Now()), Id: hex.EncodeToString(idBytes[:]), PipelineId: e.config.Pipeline.Id, Events: selected, Skipped: committedSkipped, Position: atPosition, At: metav1.Timestamp(at)}); err != nil {
			return err
		}
		lastCheckpoint = time.Now()
		checkpointPending = false
		return nil
	}
	emitCommitted := func() error {
		if !checkpointPending {
			return nil
		}
		at := committedAt
		if at.IsZero() {
			at = time.Now().UTC()
		}
		if err := emitBatch(pendingCheckpoint, committed, at); err != nil {
			return err
		}
		committed = make([]*datav1alpha1.RowEvent, 0, 128)
		committedBytes = 0
		committedSkipped = 0
		committedAt = time.Time{}
		return nil
	}
	flush := func() error {
		// Aggregate only whole committed transactions. A timer may publish this
		// independent copy while a later transaction is still being read.
		if replay.active() {
			events = rewriteReplayEvents(events, media)
		}
		replay.advance(position.Gtid)
		transactionSum := sha256.Sum256([]byte(e.config.Pipeline.Id + "/" + source.Id + "/" + position.File + "/" + strconv.FormatUint(uint64(position.Offset), 10) + "/" + position.Gtid))
		transactionID := transactionIdentity(e.config.Pipeline.Id, source.Id, transactionGTID, hex.EncodeToString(transactionSum[:]))
		selected, routeErr := e.routeTransaction(ctx, events, source.Id, transactionGTID, transactionID, commitTime, transactionOrigin)
		if routeErr != nil {
			return routeErr
		}
		selectedBytes := estimatedRowsSize(selected)
		ddl := len(selected) > 0 && selected[0].Kind == "ddl"
		if len(committed) > 0 && (ddl || committed[0].Kind == "ddl" || committedBytes+selectedBytes > inlineBatchTarget) {
			if err := emitCommitted(); err != nil {
				return err
			}
		}
		if len(selected) > 0 && committedAt.IsZero() {
			committedAt = metav1.Time(selected[0].At)
		}
		committed = append(committed, selected...)
		committedSkipped += transactionSkipped
		transactionSkipped = 0
		committedBytes += selectedBytes
		pendingCheckpoint = iproto.CloneMessage(position)
		checkpointPending = true
		events = make([]*datav1alpha1.RowEvent, 0, 128)
		transactionBytes = 0
		transactionStart = nil
		transactionGTID = ""
		transactionOrigin = nil
		commitTime = time.Time{}
		if bound != nil {
			bound.advance(position.Gtid)
			if !bound.active() {
				if err := emitCommitted(); err != nil {
					return err
				}
				return errBinlogBoundReached
			}
			// A replayed transaction keeps its batch ID when a reader resumes
			// after a lost receipt, independent of pacing or later transactions.
			if len(committed) > 0 {
				return emitCommitted()
			}
			return nil
		}
		if ddl || committedBytes >= inlineBatchTarget || len(committed) >= batchSize || batchSize == 1 && (len(committed) > 0 || time.Since(lastCheckpoint) >= idleCheckpointInterval) {
			return emitCommitted()
		}
		return nil
	}
	flushDue := func() error {
		if !checkpointPending {
			return nil
		}
		if len(committed) > 0 && time.Since(lastCheckpoint) >= batchInterval || len(committed) == 0 && time.Since(lastCheckpoint) >= idleCheckpointInterval {
			return emitCommitted()
		}
		return nil
	}

	for {
		// A timeout permits a final, throttled unrelated commit to be acknowledged
		// even if no more binlog events arrive.
		readCtx, readCancel := context.WithTimeout(ctx, min(250*time.Millisecond, batchInterval))
		event, err := stream.GetEvent(readCtx)
		readCancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				if err = flushDue(); err != nil {
					return err
				}
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return newDatabaseOperationError("source binlog stream interrupted", err)
		}
		if err = validateSourceEvent(event); err != nil {
			return err
		}
		if err = flushDue(); err != nil {
			return err
		}

		if event.Header.LogPos != 0 {
			position.Offset = event.Header.LogPos
		}
		switch data := event.Event.(type) {
		case *replication.GTIDEvent, *replication.GtidTaggedLogEvent:
			if inTransaction || len(events) > 0 || transactionOrigin != nil {
				return errors.New("GTID encountered before previous transaction committed")
			}
			transactionGTID = ""
			commitTime = time.Time{}
			if event.Header.EventType != replication.ANONYMOUS_GTID_EVENT {
				g := data.(interface {
					GTIDNext() (mysql.GTIDSet, error)
					ImmediateCommitTime() time.Time
				})
				next, err := g.GTIDNext()
				if err != nil {
					return errors.New("invalid source transaction GTID")
				}
				transactionGTID = next.String()
				commitTime = g.ImmediateCommitTime()
			}
		case *replication.RotateEvent:
			position.File = string(data.NextLogName)
			position.Offset = uint32(data.Position)
			if !inTransaction && len(events) == 0 {
				pendingCheckpoint = iproto.CloneMessage(position)
				checkpointPending = true
			}
		case *replication.XIDEvent:
			inTransaction = false
			if data.GSet != nil {
				position.Gtid = data.GSet.String()
			}
			if err = flush(); err != nil {
				return err
			}
		case *replication.QueryEvent:
			if data.GSet != nil {
				position.Gtid = data.GSet.String()
			}
			query := strings.ToUpper(strings.TrimSpace(string(data.Query)))
			if query == "BEGIN" {
				// A transaction does not begin inside another. Rows that are still held mean
				// the previous one ended with neither a COMMIT nor a ROLLBACK, and which of
				// the two it was is not known: writing them or dropping them would be a guess.
				if len(events) > 0 || transactionOrigin != nil {
					return errors.New("binlog transaction began before the previous one ended")
				}
				inTransaction = true
				transactionStart = iproto.CloneMessage(position)

				continue
			}
			if query == "ROLLBACK" {
				// The rows held for the transaction may be changes that the source could not
				// undo, those of a table that is not transactional, as well as ones it did undo,
				// and nothing tells them apart. Writing them would write what the source rolled
				// back; dropping them would lose what it kept. So a rollback after rows of a
				// replicated table stops the reader, and one after none is only the end of the
				// transaction.
				if len(events) > 0 {
					return errors.New("binlog rollback after rows of a replicated table requires explicit migration")
				}
				transactionBytes = 0
				transactionSkipped = 0
				inTransaction = false
				if err = flush(); err != nil {
					return err
				}
				continue
			}
			if query == "COMMIT" {
				inTransaction = false
				if err = flush(); err != nil {
					return err
				}
				continue
			}
			isDDL, ddlErr := e.sourceDDL(string(data.Query), string(data.Schema))
			if ddlErr != nil {
				return ddlErr
			}
			if isDDL {
				inTransaction = false
				if len(events) > 0 || transactionOrigin != nil {
					return errors.New("ddl encountered before transaction commit")
				}
				metadata = make(map[string]tableMetadata)
				if e.config.Pipeline.Parameters.SyncDdl {
					selected, selectErr := e.sourceDDLEvents(string(data.Query), string(data.Schema), time.Unix(int64(event.Header.Timestamp), 0).UTC())
					if selectErr != nil {
						return selectErr
					}
					events = append(events, selected...)
					if err = flush(); err != nil {
						return err
					}
				} else {
					slog.Warn("source ddl disabled", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("gtid", transactionGTID))
					if err = flush(); err != nil {
						return err
					}
				}
				continue
			}
			if bound != nil && !inTransaction && data.GSet != nil && transactionGTID != "" {
				// Statement events outside a transaction can end a GTID even
				// when they carry no mapped rows or recognized table DDL.
				if err = flush(); err != nil {
					return err
				}
			}
		case *replication.RowsEvent:
			inTransaction = true
			schema, table := string(data.Table.Schema), string(data.Table.Table)
			if receiptSchema != "" && schema == receiptSchema && table == loadReceiptTable && isReceiptInsert(event.Header.EventType) {
				if transactionOrigin != nil {
					return errMultipleReceiptOrigins
				}
				transactionOrigin, err = decodeReceiptOrigin(data, source.Id)
				if err != nil {
					return err
				}
				continue
			}
			if strings.HasPrefix(strings.ToLower(table), "xdts_") {
				continue
			}
			pair, selectErr := e.sourcePair(schema, table)
			if selectErr != nil {
				return selectErr
			}
			if pair == nil {
				continue
			}
			key := schema + "." + table
			meta, ok := metadata[key]
			if !ok {
				meta, err = e.readTableMetadata(ctx, source, schema, table)
				if err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					if e.config.Pipeline.Parameters.SkipSelectException && isSkippableMetadataError(err) {
						skippedRows := len(data.Rows)
						if event.Header.EventType == replication.UPDATE_ROWS_EVENTv0 || event.Header.EventType == replication.UPDATE_ROWS_EVENTv1 || event.Header.EventType == replication.UPDATE_ROWS_EVENTv2 || event.Header.EventType == replication.PARTIAL_UPDATE_ROWS_EVENT {
							skippedRows /= 2
						}
						transactionSkipped += int64(skippedRows)
						slog.Warn("source metadata event skipped", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("namespace", schema), slog.String("table", table), slog.Int("rows", len(data.Rows)))
						continue
					}
					return err
				}
				metadata[key] = meta
			}
			// The columns of the rows are those of the table as it was when they were written,
			// and the definition is those of the table as it is.
			columnsChanged := meta.definition.ColumnCount() != int(data.ColumnCount)
			mismatch := "the number of columns changed"
			if !columnsChanged {
				mismatch = meta.tableMapMismatch(data.Table)
			}
			if columnsChanged || mismatch != "" {
				if e.config.Pipeline.Parameters.SkipSelectException {
					skippedRows := len(data.Rows)
					if event.Header.EventType == replication.UPDATE_ROWS_EVENTv0 || event.Header.EventType == replication.UPDATE_ROWS_EVENTv1 || event.Header.EventType == replication.UPDATE_ROWS_EVENTv2 || event.Header.EventType == replication.PARTIAL_UPDATE_ROWS_EVENT {
						skippedRows /= 2
					}
					transactionSkipped += int64(skippedRows)
					slog.Warn("source mismatched metadata skipped", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("namespace", schema), slog.String("table", table), slog.Int("rows", len(data.Rows)), slog.String("reason", mismatch))
					continue
				}
				if columnsChanged {
					return errors.New("binlog table metadata changed; restart from checkpoint")
				}
				return newBinlogTableMismatchError(source.Id, schema, table, mismatch)
			}
			eventKind := ""
			switch event.Header.EventType {
			case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
				eventKind = "insert"
			case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2, replication.PARTIAL_UPDATE_ROWS_EVENT:
				eventKind = "update"
			case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
				eventKind = "delete"
			default:
				return errors.New("unsupported binlog row event")
			}
			step := 1
			if eventKind == "update" {
				step = 2
			}
			if len(data.Rows)%step != 0 {
				return errors.New("incomplete binlog row pair")
			}
			for i := 0; i < len(data.Rows); i += step {
				for _, values := range data.Rows[i : i+step] {
					if err := validateInlineSourceValues(values); err != nil {
						return err
					}
				}
				row := meta.newRowEvent(pair.Pair.Id, eventKind, schema, table, time.Unix(int64(event.Header.Timestamp), 0).UTC())
				if len(pair.Pair.SourceTable.KeyColumns) > 0 {
					row.Keys = append([]string(nil), pair.Pair.SourceTable.KeyColumns...)
				}
				row.Before, row.After, err = meta.decodeBinlogRowImages(data, i, eventKind)
				if err != nil {
					return newBinlogDecodeError(err, source.Id, schema, table)
				}
				events = append(events, row)
				transactionBytes += estimatedRowSize(row)
				if transactionBytes > datav1alpha1.MaxBatchSize {
					return newTransactionTooLargeError(source.Id, transactionStart, position, transactionBytes, datav1alpha1.MaxBatchSize)
				}
			}
		}
	}
}

func (e *Engine) readTableMetadata(ctx context.Context, source *corev1alpha1.DataSource, schema, table string) (tableMetadata, error) {
	db, err := e.databases.Open(source)
	if err != nil {
		return tableMetadata{}, err
	}
	rows, err := db.QueryContext(ctx, "SELECT COLUMN_NAME,COLUMN_KEY,DATA_TYPE,COLUMN_TYPE,CHARACTER_SET_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION", schema, table)
	if err != nil {
		return tableMetadata{}, newTableOperationError("source table metadata lookup failed", err, source.Id, schema, table)
	}
	defer rows.Close()
	meta := tableMetadata{definition: sqlvalue.NewTable(nil)}
	for rows.Next() {
		var name, key, dataKind, definition string
		var charset sql.NullString
		if err = rows.Scan(&name, &key, &dataKind, &definition, &charset); err != nil {
			return meta, newTableOperationError("source table metadata read failed", err, source.Id, schema, table)
		}
		if err = meta.definition.AddColumn(name, key, dataKind, definition); err != nil {
			return meta, newTableOperationError("source column definition invalid", err, source.Id, schema, table)
		}
		if charset.Valid {
			meta.definition.SetCharset(name, charset.String)
		}
	}
	if err = rows.Err(); err != nil {
		return meta, newTableOperationError("source table metadata interrupted", err, source.Id, schema, table)
	}
	if meta.definition.ColumnCount() == 0 {
		return meta, &missingTableMetadataError{}
	}
	return meta, nil
}

func (m tableMetadata) decodeBinlogRowImages(event *replication.RowsEvent, index int, kind string) (map[string]*valuev1alpha1.SQLValue, map[string]*valuev1alpha1.SQLValue, error) {
	decode := func(index int) (map[string]*valuev1alpha1.SQLValue, error) {
		var skipped []int
		if index < len(event.SkippedColumns) {
			skipped = event.SkippedColumns[index]
		}
		return m.definition.DecodeBinlogRow(event.Rows[index], skipped)
	}
	if kind == "insert" {
		after, err := decode(index)
		return nil, after, err
	}
	before, err := decode(index)
	if err != nil || kind == "delete" {
		return before, nil, err
	}
	if kind != "update" {
		return nil, nil, errors.New("unsupported binlog row event")
	}
	after, err := decode(index + 1)
	if err != nil {
		return nil, nil, err
	}
	for name, value := range before {
		if _, exists := after[name]; !exists {
			after[name] = value
		}
	}
	return before, after, nil
}

// The replication library logs connection configuration. Suppress its internal
// logger so credentials never reach the application log handler.
type discardLogHandler struct{}

// Enabled suppresses replication-library logging at every level.
func (discardLogHandler) Enabled(context.Context, slog.Level) bool { return false }

// Handle discards a record without inspecting connection details.
func (discardLogHandler) Handle(context.Context, slog.Record) error { return nil }

// WithAttrs keeps suppression enabled for handlers carrying attributes.
func (discardLogHandler) WithAttrs([]slog.Attr) slog.Handler { return discardLogHandler{} }

// WithGroup keeps suppression enabled for grouped handlers.
func (discardLogHandler) WithGroup(string) slog.Handler { return discardLogHandler{} }

// CurrentPosition reads a source position only; it never advances a checkpoint.
func (e *Engine) CurrentPosition(ctx context.Context) (*corev1alpha1.Position, error) {
	if len(e.config.Pairs) == 0 {
		return &corev1alpha1.Position{}, errors.New("pipeline has no pairs")
	}
	source := iproto.CloneMessage(e.config.Pairs[0].Source)
	db, err := e.databases.Open(source)
	if err != nil {
		return &corev1alpha1.Position{}, err
	}
	return readCurrentPosition(ctx, db)
}
func readCurrentPosition(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) (*corev1alpha1.Position, error) {
	start := &corev1alpha1.Position{}
	{
		rows, queryErr := db.QueryContext(ctx, "SHOW BINARY LOG STATUS")
		if queryErr != nil {
			rows, queryErr = db.QueryContext(ctx, "SHOW MASTER STATUS")
		}
		if queryErr != nil {
			return start, newDatabaseOperationError("cannot read source starting position", queryErr)
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			return start, err
		}
		if !rows.Next() {
			rows.Close()
			return start, errors.New("source binlog is not enabled")
		}
		values := make([]any, len(cols))
		pointers := make([]any, len(cols))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err = rows.Scan(pointers...); err != nil {
			rows.Close()
			return start, err
		}
		for i, name := range cols {
			value := fmt.Sprint(values[i])
			if b, ok := values[i].([]byte); ok {
				value = string(b)
			}
			if strings.EqualFold(name, "File") {
				start.File = value
			}
			if strings.EqualFold(name, "Position") {
				offset, parseErr := strconv.ParseUint(value, 10, 32)
				if parseErr != nil {
					rows.Close()
					return start, errors.New("invalid source binlog position")
				}
				start.Offset = uint32(offset)
			}
			if strings.EqualFold(name, "Executed_Gtid_Set") {
				start.Gtid = value
			}
		}
		rows.Close()
		if start.File == "" {
			return start, errors.New("source position unavailable")
		}
	}
	return start, nil
}

// newBinlogSyncerConfig disables client reconnects. Retrying within a partially read
// transaction can duplicate rows. The node restarts from its confirmed checkpoint and reuses
// retained batch identities.
func newBinlogSyncerConfig(source *corev1alpha1.DataSource, serverID uint32) (replication.BinlogSyncerConfig, error) {
	port := source.Port
	if port == 0 {
		port = 3306
	}
	cfg := replication.BinlogSyncerConfig{ServerID: serverID, Flavor: "mysql", Host: source.Host, Port: uint16(port), User: source.Username, Password: source.Password, Charset: source.Charset, ReadTimeout: 30 * time.Second, HeartbeatPeriod: 10 * time.Second, DisableRetrySync: true, ParseTime: false, UseDecimal: false, VerifyChecksum: true, RenderJSONAsMySQLText: true, Logger: slog.New(discardLogHandler{})}
	properties, err := database.NewConfig(source)
	if err != nil {
		return cfg, err
	}
	properties.ConfigureBinlog(&cfg, source.Host)
	cfg.RowsEventDecodeFunc = decodeRows
	return cfg, nil
}

// newTransactionTooLargeError reports that the open transaction holds more than a batch can,
// and a transaction is never split across batches. Nothing makes it smaller, and the reader
// would read as far again on every start, so the error says where the transaction is and
// what can be done: whoever decides that its rows may be lost to the target can move the
// pipeline past it.
func newTransactionTooLargeError(endpointID string, began, passed *corev1alpha1.Position, size, limit int) error {
	reason := "the open transaction holds at least " + strconv.Itoa(size) + " bytes of json, over the limit of " + strconv.Itoa(limit)
	if began.GetFile() != "" {
		reason += "; it began at " + formatSourcePosition(began)
	}
	reason += "; the limit was passed at " + formatSourcePosition(passed) +
		"; to skip the transaction, stop the channel and reset the position of the pipeline to its end, which leaves its rows out of the target; otherwise make it smaller at the source"
	return &databaseOperationError{operation: "source transaction exceeds size limit", class: "transaction_too_large", reason: reason, causeType: "limit", endpointID: endpointID}
}

// formatSourcePosition is a binlog position as a file and an offset.
func formatSourcePosition(position *corev1alpha1.Position) string {
	if position.GetFile() == "" {
		return "an unknown position"
	}
	return position.GetFile() + ":" + strconv.FormatUint(uint64(position.GetOffset()), 10)
}

// newBinlogDecodeError reports a row of the binlog that could not be decoded. Text that is
// not well formed is said so, with its column and character set; any other failure keeps
// only the sanitized diagnostics.
func newBinlogDecodeError(cause error, endpointID, schema, table string) error {
	if text, ok := errors.AsType[*sqlvalue.MalformedTextError](cause); ok {
		return &databaseOperationError{operation: "binlog column decoding failed", class: "malformed_text", reason: text.Error(), causeType: reflect.TypeOf(text).String(), endpointID: endpointID, schema: schema, table: table}
	}
	return newTableOperationError("binlog column decoding failed", cause, endpointID, schema, table)
}
