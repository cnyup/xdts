package engine

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/mapping"
	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

type targetColumnMetadataKey struct{ sourceID, schema, table string }

func (e *Engine) readTargetColumnTypes(ctx context.Context, source *corev1alpha1.DataSource, schema, table string, metadata map[targetColumnMetadataKey]map[string]string) (map[string]string, error) {
	db, err := e.databases.Open(source)
	if err != nil {
		return nil, err
	}
	key := targetColumnMetadataKey{source.Id, schema, table}
	if types, exists := metadata[key]; exists {
		// Preserve both source-property validation above and the cancellation
		// check that QueryContext performs when metadata is not reused.
		if ctx.Err() != nil {
			return nil, newTableOperationError("target table metadata lookup failed", ctx.Err(), source.Id, schema, table)
		}
		return types, nil
	}
	query := "SELECT COLUMN_NAME,DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION"
	rows, err := db.QueryContext(ctx, query, schema, table)
	if err != nil {
		return nil, newTableOperationError("target table metadata lookup failed", err, source.Id, schema, table)
	}
	defer rows.Close()
	types := make(map[string]string)
	for rows.Next() {
		var name, dataType string
		if err = rows.Scan(&name, &dataType); err != nil {
			return nil, newTableOperationError("target table metadata read failed", err, source.Id, schema, table)
		}
		types[strings.ToLower(name)] = sqlvalue.Category(dataType)
	}
	if err = rows.Err(); err != nil {
		return nil, newTableOperationError("target table metadata interrupted", err, source.Id, schema, table)
	}
	if len(types) == 0 {
		return nil, errors.New("target table has no visible metadata")
	}
	if metadata != nil {
		// Cache the schema for this invocation only. Each event owns its column kinds.
		metadata[key] = types
	}
	return types, nil
}
func (e *Engine) transformTarget(ctx context.Context, event *datav1alpha1.RowEvent, source *corev1alpha1.DataSource, metadata map[targetColumnMetadataKey]map[string]string) (*datav1alpha1.RowEvent, error) {
	parameters := iproto.CloneMessage(e.config.Pipeline.Parameters)
	types, err := e.readTargetColumnTypes(ctx, source, event.Schema, event.Table, metadata)
	if err != nil {
		return event, err
	}
	options := mapping.TargetOptions{ConvertValues: parameters.UseTableTransform}
	return options.TransformTargetColumns(event, types)
}

type missingTableMetadataError struct{}

// Error identifies a metadata lookup that returned no visible columns.
func (*missingTableMetadataError) Error() string { return "source table has no visible metadata" }
func isSkippableMetadataError(err error) bool {
	var missing *missingTableMetadataError
	return errors.As(err, &missing)
}

func primaryKeyChanged(event *datav1alpha1.RowEvent) bool {
	if event.Kind != "update" {
		return false
	}
	for _, key := range event.Keys {
		old, oldOK := event.Before[key]
		current, currentOK := event.After[key]
		if oldOK && currentOK && !proto.Equal(old, current) {
			return true
		}
	}
	return false
}
