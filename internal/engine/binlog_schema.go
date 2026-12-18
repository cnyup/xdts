package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"xdts.io/mysql/internal/engine/sqlvalue"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

type binlogTableDefinition struct {
	full *replication.TableMapEvent
	meta tableMetadata
}

type binlogSchema struct {
	tables   map[ddlTable]binlogTableDefinition
	charsets map[uint64]string
}

func (s *binlogSchema) table(ctx context.Context, e *Engine, source *corev1alpha1.DataSource, event *replication.TableMapEvent) (tableMetadata, error) {
	name := ddlTable{schema: string(event.Schema), name: string(event.Table)}
	previous, exists := s.tables[name]
	if len(event.ColumnName) == 0 {
		if exists && previous.full == nil {
			return previous.meta, nil
		}
		meta, err := e.readTableMetadata(ctx, source, name.schema, name.name)
		if err != nil {
			return tableMetadata{}, err
		}
		s.tables[name] = binlogTableDefinition{meta: meta}
		return meta, nil
	}
	if previous.full != nil && sameBinlogDefinition(previous.full, event) {
		return previous.meta, nil
	}
	// The table map travels with the row event at its original binlog position.
	// A later ALTER or a selector restart cannot change this definition.
	columns, err := historicalBinlogColumns(event)
	if err != nil {
		return tableMetadata{}, newHistoricalDefinitionError(source.Id, name, err)
	}
	definitions := make([]sqlvalue.BinlogColumn, len(columns))
	for i, column := range columns {
		if column.collation != 0 {
			if s.charsets == nil {
				s.charsets, err = e.readBinlogCharsets(ctx, source)
				if err != nil {
					return tableMetadata{}, err
				}
			}
			charset, known := s.charsets[column.collation]
			if !known {
				return tableMetadata{}, newHistoricalDefinitionError(source.Id, name,
					fmt.Errorf("unknown historical collation ID %d", column.collation))
			}
			column.Charset = charset
		}
		if len(column.Labels) != 0 {
			labels, err := e.binlogLabels(ctx, source, column.Charset, column.Labels)
			if err != nil {
				if _, databaseFailure := errors.AsType[*databaseOperationError](err); databaseFailure {
					return tableMetadata{}, err
				}
				return tableMetadata{}, newHistoricalDefinitionError(source.Id, name, err)
			}
			column.Labels = labels
		}
		if column.Charset == "binary" {
			switch column.Type {
			case "char":
				column.Type = "binary"
			case "varchar":
				column.Type = "varbinary"
			case "tinytext":
				column.Type = "tinyblob"
			case "text":
				column.Type = "blob"
			case "mediumtext":
				column.Type = "mediumblob"
			case "longtext":
				column.Type = "longblob"
			}
		}
		definitions[i] = column.BinlogColumn
	}
	table, err := sqlvalue.NewBinlogTable(definitions, event.PrimaryKey)
	if err != nil {
		return tableMetadata{}, newHistoricalDefinitionError(source.Id, name, err)
	}
	meta := tableMetadata{definition: table}
	s.tables[name] = binlogTableDefinition{full: event, meta: meta}
	return meta, nil
}

type historicalBinlogColumn struct {
	sqlvalue.BinlogColumn
	collation uint64
}

func historicalBinlogColumns(event *replication.TableMapEvent) ([]historicalBinlogColumn, error) {
	count := len(event.ColumnName)
	if uint64(count) != event.ColumnCount || len(event.ColumnType) != count || len(event.ColumnMeta) != count ||
		len(event.SignednessBitmap) != (numericColumns(event)+7)/8 || len(event.PrimaryKey) != len(event.PrimaryKeyPrefix) {
		return nil, errors.New("incomplete binlog column metadata")
	}
	collations, err := historicalCollations(event, event.IsCharacterColumn, event.DefaultCharset, event.ColumnCharset)
	if err != nil {
		return nil, err
	}
	labelCollations, err := historicalCollations(event, event.IsEnumOrSetColumn, event.EnumSetDefaultCharset, event.EnumSetColumnCharset)
	if err != nil {
		return nil, err
	}
	unsigned := event.UnsignedMap()
	enums, sets := event.EnumStrValue, event.SetStrValue
	enumIndex, setIndex := 0, 0
	columns := make([]historicalBinlogColumn, count)
	for index, name := range event.ColumnName {
		column := &columns[index]
		column.Name = string(name)
		column.Unsigned = unsigned[index]
		column.collation = collations[index]
		switch {
		case event.IsEnumColumn(index):
			if enumIndex >= len(enums) {
				return nil, errors.New("missing historical enum labels")
			}
			column.Type, column.Labels = "enum", binlogLabelsAsStrings(enums[enumIndex])
			column.collation = labelCollations[index]
			enumIndex++
		case event.IsSetColumn(index):
			if setIndex >= len(sets) {
				return nil, errors.New("missing historical set labels")
			}
			column.Type, column.Labels = "set", binlogLabelsAsStrings(sets[setIndex])
			column.collation = labelCollations[index]
			setIndex++
		default:
			column.Type = historicalColumnType(event.ColumnType[index], event.ColumnMeta[index])
			if column.Type == "" {
				return nil, fmt.Errorf("unsupported binlog type %d for column %q", event.ColumnType[index], name)
			}
		}
	}
	if enumIndex != len(enums) || setIndex != len(sets) {
		return nil, errors.New("unexpected historical enum or set labels")
	}
	return columns, nil
}

func binlogLabelsAsStrings(raw [][]byte) []string {
	labels := make([]string, len(raw))
	for i, label := range raw {
		labels[i] = string(label)
	}
	return labels
}

func historicalCollations(table *replication.TableMapEvent, include func(int) bool, defaults, columns []uint64) (map[int]uint64, error) {
	var indexes []int
	for index := range table.ColumnType {
		if include(index) {
			indexes = append(indexes, index)
		}
	}
	result := make(map[int]uint64, len(indexes))
	if len(defaults) == 0 {
		if len(columns) != len(indexes) || slices.Contains(columns, 0) {
			return nil, errors.New("incomplete binlog collation metadata")
		}
		for i, column := range indexes {
			result[column] = columns[i]
		}
		return result, nil
	}
	if len(indexes) == 0 || len(columns) != 0 || len(defaults)%2 == 0 || defaults[0] == 0 {
		return nil, errors.New("invalid binlog default collation metadata")
	}
	for _, index := range indexes {
		result[index] = defaults[0]
	}
	seen := make(map[uint64]bool)
	for i := 1; i < len(defaults); i += 2 {
		column, id := defaults[i], defaults[i+1]
		if column >= uint64(len(indexes)) || seen[column] || id == 0 {
			return nil, errors.New("invalid binlog column collation metadata")
		}
		seen[column] = true
		result[indexes[column]] = id
	}
	return result, nil
}

func historicalColumnType(code byte, meta uint16) string {
	switch code {
	case mysql.MYSQL_TYPE_TINY:
		return "tinyint"
	case mysql.MYSQL_TYPE_SHORT:
		return "smallint"
	case mysql.MYSQL_TYPE_INT24:
		return "mediumint"
	case mysql.MYSQL_TYPE_LONG:
		return "int"
	case mysql.MYSQL_TYPE_LONGLONG:
		return "bigint"
	case mysql.MYSQL_TYPE_FLOAT:
		return "float"
	case mysql.MYSQL_TYPE_DOUBLE:
		return "double"
	case mysql.MYSQL_TYPE_DECIMAL, mysql.MYSQL_TYPE_NEWDECIMAL:
		return "decimal"
	case mysql.MYSQL_TYPE_BIT:
		return "bit"
	case mysql.MYSQL_TYPE_YEAR:
		return "year"
	case mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE:
		return "date"
	case mysql.MYSQL_TYPE_TIME, mysql.MYSQL_TYPE_TIME2:
		return "time"
	case mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_DATETIME2:
		return "datetime"
	case mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
		return "timestamp"
	case mysql.MYSQL_TYPE_STRING:
		return "char"
	case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING:
		return "varchar"
	case mysql.MYSQL_TYPE_BLOB:
		switch meta {
		case 1:
			return "tinytext"
		case 2:
			return "text"
		case 3:
			return "mediumtext"
		case 4:
			return "longtext"
		}
	case mysql.MYSQL_TYPE_JSON:
		return "json"
	case mysql.MYSQL_TYPE_GEOMETRY:
		return "geometry"
	}
	return ""
}

func sameBinlogDefinition(a, b *replication.TableMapEvent) bool {
	if a == b {
		return true
	}
	return a.ColumnCount == b.ColumnCount && bytes.Equal(a.ColumnType, b.ColumnType) && slices.Equal(a.ColumnMeta, b.ColumnMeta) &&
		slices.EqualFunc(a.ColumnName, b.ColumnName, bytes.Equal) && bytes.Equal(a.SignednessBitmap, b.SignednessBitmap) &&
		slices.Equal(a.DefaultCharset, b.DefaultCharset) && slices.Equal(a.ColumnCharset, b.ColumnCharset) &&
		slices.Equal(a.EnumSetDefaultCharset, b.EnumSetDefaultCharset) && slices.Equal(a.EnumSetColumnCharset, b.EnumSetColumnCharset) &&
		slices.EqualFunc(a.EnumStrValue, b.EnumStrValue, sameBinlogLabels) && slices.EqualFunc(a.SetStrValue, b.SetStrValue, sameBinlogLabels) &&
		slices.Equal(a.PrimaryKey, b.PrimaryKey) && slices.Equal(a.PrimaryKeyPrefix, b.PrimaryKeyPrefix)
}

func sameBinlogLabels(a, b [][]byte) bool { return slices.EqualFunc(a, b, bytes.Equal) }

func newHistoricalDefinitionError(sourceID string, table ddlTable, cause error) error {
	return &databaseOperationError{operation: "historical binlog table definition unavailable", class: "table_definition_changed",
		reason: cause.Error(), causeType: "definition", endpointID: sourceID, schema: table.schema, table: table.name}
}

func (e *Engine) readBinlogCharsets(ctx context.Context, source *corev1alpha1.DataSource) (map[uint64]string, error) {
	db, err := e.databases.Open(source)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, "SELECT ID, CHARACTER_SET_NAME FROM INFORMATION_SCHEMA.COLLATIONS")
	if err != nil {
		return nil, newDatabaseOperationError("historical binlog collations lookup failed", err)
	}
	defer rows.Close()
	result := make(map[uint64]string)
	for rows.Next() {
		var id uint64
		var charset string
		if err := rows.Scan(&id, &charset); err != nil {
			return nil, newDatabaseOperationError("historical binlog collation read failed", err)
		}
		result[id] = charset
	}
	if err := rows.Err(); err != nil {
		return nil, newDatabaseOperationError("historical binlog collation read interrupted", err)
	}
	return result, nil
}

func (e *Engine) binlogLabels(ctx context.Context, source *corev1alpha1.DataSource, charset string, raw []string) ([]string, error) {
	out := make([]string, len(raw))
	for i, label := range raw {
		if decoded, ok := sqlvalue.BinlogLabel(charset, label); ok {
			out[i] = decoded
			continue
		}
		// Decode with the source's charset registry when the label is not in a
		// locally supported encoding. Require an exact round trip to rule out
		// lossy substitution. No current table definition is read.
		if !metav1.ValidIdentifier(charset) {
			return nil, errors.New("invalid historical binlog label charset")
		}
		db, err := e.databases.Open(source)
		if err != nil {
			return nil, err
		}
		query := "SELECT CONVERT(label USING utf8mb4), CAST(CONVERT(CONVERT(label USING utf8mb4) USING " + charset + ") AS BINARY)" +
			" FROM (SELECT CONVERT(CAST(? AS BINARY) USING " + charset + ") AS label) AS historical_label"
		var roundTrip string
		if err := db.QueryRowContext(ctx, query, []byte(label)).Scan(&out[i], &roundTrip); err != nil {
			return nil, newDatabaseOperationError("historical binlog label conversion failed", err)
		}
		if roundTrip != label || !utf8.ValidString(out[i]) {
			return nil, errors.New("historical binlog label conversion would lose data")
		}
	}
	return out, nil
}
