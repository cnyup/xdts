package engine

import (
	"context"
	"errors"
	"strings"

	"xdts.io/mysql/internal/engine/row"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const metadataLimit = 10000

// InspectSource runs on a command worker and returns values only. Credentials
// and connection details never appear in results or database errors.
func (e *Engine) InspectSource(ctx context.Context, sourceID, namespace, table, action string) (*runtimev1alpha1.MetadataResult, error) {
	var source = &corev1alpha1.DataSource{}
	found := false
	for _, pair := range e.config.Pairs {
		if pair.Source.Id == sourceID {
			source = iproto.CloneMessage(pair.Source)
			found = true
			break
		}
		if pair.Target.Id == sourceID {
			source = iproto.CloneMessage(pair.Target)
			found = true
			break
		}
	}
	if !found {
		return nil, errors.New("metadata datasource is not assigned to pipeline")
	}
	query, args, err := buildMetadataQuery(namespace, table, action)
	if err != nil {
		return nil, err
	}
	db, err := e.databases.Open(source)
	if err != nil {
		return nil, err
	}
	result := &runtimev1alpha1.MetadataResult{}
	switch action {
	case "list-databases":
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, newDatabaseOperationError("database metadata lookup failed", err)
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err = rows.Scan(&name); err != nil {
				return nil, newDatabaseOperationError("database metadata read failed", err)
			}
			result.Schemas = append(result.Schemas, name)
			if len(result.Schemas) > metadataLimit {
				return nil, errors.New("database metadata exceeds result limit")
			}
		}
		if err = rows.Err(); err != nil {
			return nil, newDatabaseOperationError("database metadata interrupted", err)
		}
	case "list-tables":
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, newDatabaseOperationError("table metadata lookup failed", err)
		}
		defer rows.Close()
		for rows.Next() {
			var entry = &runtimev1alpha1.TableMetadata{}
			if err = rows.Scan(&entry.Schema, &entry.Name); err != nil {
				return nil, newDatabaseOperationError("table metadata read failed", err)
			}
			result.Tables = append(result.Tables, entry)
			if len(result.Tables) > metadataLimit {
				return nil, errors.New("table metadata exceeds result limit")
			}
		}
		if err = rows.Err(); err != nil {
			return nil, newDatabaseOperationError("table metadata interrupted", err)
		}
	case "list-columns":
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, newDatabaseOperationError("column metadata lookup failed", err)
		}
		defer rows.Close()
		for rows.Next() {
			var entry = &runtimev1alpha1.ColumnMetadata{}
			var nullable, key string
			if err = rows.Scan(&entry.Name, &entry.DataKind, &nullable, &key); err != nil {
				return nil, newDatabaseOperationError("column metadata read failed", err)
			}
			entry.Nullable = nullable == "YES"
			entry.PrimaryKey = key == "PRI"
			result.Columns = append(result.Columns, entry)
			if len(result.Columns) > metadataLimit {
				return nil, errors.New("column metadata exceeds result limit")
			}
		}
		if err = rows.Err(); err != nil {
			return nil, newDatabaseOperationError("column metadata interrupted", err)
		}
	default:
		return nil, errors.New("unsupported metadata action")
	}
	return result, nil
}

func (e *Engine) validateLoadBatch(batch *datav1alpha1.DataBatch) error {
	seenTransactions := make(map[string]bool)
	previous := ""
	for index, event := range batch.Events {
		if index > 0 && event.TransactionId != previous && seenTransactions[event.TransactionId] {
			return errors.New("source transaction events are not contiguous")
		}
		seenTransactions[event.TransactionId] = true
		previous = event.TransactionId
	}
	for _, event := range batch.Events {
		if event.TransactionId != "" && !metav1.ValidID(event.TransactionId) {
			return errors.New("invalid event transaction identity")
		}
		pair, found := e.findPair(event.PairId)
		if !found {
			return errors.New("load event refers to unknown pair")
		}
		if !e.mappings[pair.Pair.Id].MatchesTarget(event.Schema, event.Table) {
			return errors.New("load event target does not match configured media")
		}
		if strings.HasPrefix(strings.ToLower(event.Table), "xdts_") {
			return errors.New("load event targets reserved internal table")
		}
		if event.Kind == "ddl" {
			if !e.config.Pipeline.Parameters.SyncDdl {
				return errors.New("ddl synchronization is disabled")
			}
			stmt, err := parseDDL(event.Sql, event.Schema)
			if err != nil {
				return err
			}
			for _, table := range stmt.tables {
				if !e.mappings[pair.Pair.Id].MatchesTarget(table.schema, table.name) || strings.HasPrefix(strings.ToLower(table.name), "xdts_") {
					return errors.New("load ddl references unassigned target table")
				}
			}
			continue
		}
		if err := e.checkKeyless(event); err != nil {
			return err
		}
		if len(pair.Pair.TargetTable.KeyColumns) > 0 && !row.SameColumnSet(event.Keys, pair.Pair.TargetTable.KeyColumns) {
			return errors.New("load event keys do not match target keys")
		}
		if _, _, err := buildRowDML(event, e.config.Pipeline.Parameters.ConflictPolicy, e.config.Channel.SyncMode); err != nil {
			return err
		}
	}
	return nil
}

func buildMetadataQuery(namespace, table, action string) (string, []any, error) {
	switch action {
	case "list-databases":
		return "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME LIMIT 10001", nil, nil
	case "list-tables":
		if !metav1.ValidIdentifier(namespace) {
			return "", nil, errors.New("invalid metadata namespace")
		}
		return "SELECT TABLE_SCHEMA,TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME LIMIT 10001", []any{namespace}, nil
	case "list-columns":
		if !metav1.ValidIdentifier(namespace) || !metav1.ValidIdentifier(table) {
			return "", nil, errors.New("invalid metadata table")
		}
		return "SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,COLUMN_KEY FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION LIMIT 10001", []any{namespace, table}, nil
	default:
		return "", nil, errors.New("unsupported metadata action")
	}
}

func collectTableMetrics(events []*datav1alpha1.RowEvent) []*telemetryv1alpha1.TableMetric {
	out := make([]*telemetryv1alpha1.TableMetric, 0)
	indices := make(map[string]int)
	for _, event := range events {
		if event.Kind == "ddl" {
			continue
		}
		key := event.PairId + "/" + event.Schema + "/" + event.Table
		index, found := indices[key]
		if !found {
			index = len(out)
			indices[key] = index
			out = append(out, &telemetryv1alpha1.TableMetric{PairId: event.PairId, Schema: event.Schema, Table: event.Table})
		}
		metric := out[index]
		metric.Rows++
		// The rows are loaded, so this is a metric only; a row that cannot be sized adds nothing.
		encodedSize, _ := iproto.EncodedJSONSize(event)
		metric.Bytes += int64(encodedSize)
		switch event.Kind {
		case "insert":
			metric.Inserted++
		case "update":
			metric.Updated++
		case "delete":
			metric.Deleted++
		}
	}
	return out
}
