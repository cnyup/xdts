package sqlvalue

import (
	"errors"
	"unicode/utf8"
)

// BinlogColumn contains the historical attributes needed to decode rows.
type BinlogColumn struct {
	Name, Type, Charset string
	Unsigned            bool
	Labels              []string
}

// NewBinlogTable compiles a table in column order and preserves the order of
// its primary-key definition separately.
func NewBinlogTable(columns []BinlogColumn, primaryKey []uint64) (*Table, error) {
	table := NewTable(nil)
	for _, column := range columns {
		if column.Name == "" || !utf8.ValidString(column.Name) || table.DataType(column.Name) != "" {
			return nil, errors.New("invalid historical binlog column name")
		}
		var labels []string
		if column.Type == "enum" || column.Type == "set" {
			limit := 65535
			if column.Type == "set" {
				limit = 64
			}
			if len(column.Labels) == 0 || len(column.Labels) > limit {
				return nil, errors.New("invalid historical binlog enum or set labels")
			}
			labels = append([]string(nil), column.Labels...)
		}
		table.addColumn(column.Name, mysqlColumn{dataType: column.Type, unsigned: column.Unsigned, charset: column.Charset, labels: labels})
	}
	seenKeys := make(map[uint64]bool, len(primaryKey))
	for _, index := range primaryKey {
		if index >= uint64(len(columns)) || seenKeys[index] {
			return nil, errors.New("invalid historical binlog primary key")
		}
		seenKeys[index] = true
		table.keys = append(table.keys, columns[index].Name)
	}
	return table, nil
}

// BinlogLabel converts known historical character encodings. Consult MySQL for
// labels in server-specific encodings when it returns false.
func BinlogLabel(charset, label string) (string, bool) {
	if wideCharset(charset) {
		return decodeWideText(charset, []byte(label))
	}
	if charset == "utf8" || charset == "utf8mb3" || charset == "utf8mb4" {
		return label, utf8.ValidString(label)
	}
	for i := range len(label) {
		if label[i] >= utf8.RuneSelf {
			return "", false
		}
	}
	return label, true
}
