package engine

import (
	"context"
	"errors"
	"strings"

	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimepb "xdts.io/mysql/proto/runtime/v1alpha1"
)

// InspectKeys uses the same effective mapping and ordered lookup key as SyncKeys.
// An empty table requests the list of mapped base tables. For a selected table
// only the effective key columns and the resolved target are returned.
func (e *Engine) InspectKeys(ctx context.Context, schema, name string) (*runtimepb.MetadataResult, error) {
	source, err := e.keySource()
	if err != nil {
		return nil, err
	}
	db, err := e.databases.Open(source)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, newDatabaseOperationError("key metadata connection unavailable", err)
	}
	defer conn.Close()
	if schema == "" && name == "" {
		rows, err := conn.QueryContext(ctx, "SELECT TABLE_SCHEMA,TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE' AND TABLE_SCHEMA NOT IN ('mysql','sys','performance_schema','information_schema') ORDER BY TABLE_SCHEMA,TABLE_NAME LIMIT 100001")
		if err != nil {
			return nil, newDatabaseOperationError("key table enumeration failed", err)
		}
		defer rows.Close()
		result := &runtimepb.MetadataResult{}
		for count := 0; rows.Next(); count++ {
			if count >= 100000 {
				return nil, errors.New("key table enumeration exceeds scan limit")
			}
			var table runtimepb.TableMetadata
			if err = rows.Scan(&table.Schema, &table.Name); err != nil {
				return nil, newDatabaseOperationError("key table metadata read failed", err)
			}
			if !validKeyTable(table.Schema, table.Name) {
				continue
			}
			pair, err := e.sourcePair(table.Schema, table.Name)
			if err != nil {
				return nil, err
			}
			if pair == nil {
				continue
			}
			if len(result.Tables) >= metadataLimit {
				return nil, errors.New("key table list exceeds result limit")
			}
			result.Tables = append(result.Tables, &table)
		}
		if err = rows.Err(); err != nil {
			return nil, newDatabaseOperationError("key table enumeration interrupted", err)
		}
		return result, nil
	}
	if !validKeyTable(schema, name) {
		return nil, errors.New("unsupported key table")
	}
	pair, err := e.sourcePair(schema, name)
	if err != nil {
		return nil, err
	}
	if pair == nil {
		return nil, errors.New("the pipeline does not synchronize that table")
	}
	table := snapshotTable{pair: pair, schema: schema, name: name}
	if err = table.readKeyMetadata(ctx, conn); err != nil {
		return nil, err
	}
	targetSchema, targetName, err := e.mappings[pair.Pair.Id].MapNames(schema, name)
	if err != nil {
		return nil, err
	}
	result := &runtimepb.MetadataResult{Tables: []*runtimepb.TableMetadata{{Schema: targetSchema, Name: targetName}}}
	if len(table.keys) > runtimepb.MaxCommandKeyColumns {
		return nil, errors.New("key exceeds 8 columns")
	}
	for _, key := range table.keys {
		kind := table.metadata.definition.DataType(key)
		switch table.keyKind(key) {
		case 'u':
			kind += " unsigned"
		case 's', 'i', 't':
		default:
			return nil, errors.New("unsupported key column type: " + kind)
		}
		result.Columns = append(result.Columns, &runtimepb.ColumnMetadata{Name: key, DataKind: kind})
	}
	return result, nil
}

func validKeyTable(schema, name string) bool {
	return metav1.ValidIdentifier(schema) && metav1.ValidIdentifier(name) && !strings.HasPrefix(strings.ToLower(name), "xdts_")
}
