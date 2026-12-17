package engine

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"xdts.io/mysql/internal/engine/sqlvalue"
)

// tableMapMismatch reports changes that could corrupt positional decoding when the reader lags
// behind a schema change. Check signedness, column order and ENUM/SET labels when the binlog
// supplies them. The caller checks column counts separately.
func (m tableMetadata) tableMapMismatch(table *replication.TableMapEvent) string {
	count := m.definition.ColumnCount()
	if table == nil || int(table.ColumnCount) != count || len(table.ColumnType) != count || len(table.ColumnMeta) != count {
		return ""
	}
	names := table.ColumnNameString()
	if len(names) != count {
		names = nil
	}
	// The labels are those of the enums and of the sets in the order of their columns.
	enums, sets := table.EnumStrValueString(), table.SetStrValueString()
	// The source says the signedness of the numeric columns only, one bit for each, so a bitmap
	// of another length was made for other columns than these and is not read.
	bitmap := table.SignednessBitmap
	if len(bitmap) != (numericColumns(table)+7)/8 {
		bitmap = nil
	}
	numeric, enum, set := 0, 0, 0
	for i := 0; i < count; i++ {
		name := m.definition.Column(i)
		kind := m.definition.DataType(name)
		var unsigned, known bool
		if table.IsNumericColumn(i) {
			if bitmap != nil {
				unsigned, known = bitmap[numeric/8]&(0x80>>(numeric%8)) != 0, true
			}
			numeric++
		}
		if names != nil && !strings.EqualFold(names[i], name) {
			return fmt.Sprintf("column %d is named %s in the binlog and %s in the table", i+1, strconv.Quote(names[i]), strconv.Quote(name))
		}
		switch {
		case table.IsEnumColumn(i):
			enum++
			if kind != "enum" {
				return fmt.Sprintf("column %s is an enum in the binlog and %s in the table", strconv.Quote(name), describeKind(kind))
			}
			if enum <= len(enums) && labelsDiffer(enums[enum-1], m.definition.Labels(name)) {
				return fmt.Sprintf("column %s has other labels in the binlog than in the table", strconv.Quote(name))
			}
		case table.IsSetColumn(i):
			set++
			if kind != "set" {
				return fmt.Sprintf("column %s is a set in the binlog and %s in the table", strconv.Quote(name), describeKind(kind))
			}
			if set <= len(sets) && labelsDiffer(sets[set-1], m.definition.Labels(name)) {
				return fmt.Sprintf("column %s has other labels in the binlog than in the table", strconv.Quote(name))
			}
		}
		if table.ColumnType[i] == mysql.MYSQL_TYPE_YEAR || kind == "year" || sqlvalue.Category(kind) != "number" {
			continue
		}
		if known && unsigned != m.definition.Unsigned(name) {
			return fmt.Sprintf("column %s is %s in the binlog and %s in the table", strconv.Quote(name), signedness(unsigned), signedness(!unsigned))
		}
		// An unsigned column keeps the bits of its width; a number that is wider than that
		// loses the rest.
		eventBits, event := binlogIntegerBits(table.ColumnType[i])
		tableBits, definition := integerBits(kind)
		if event && definition && m.definition.Unsigned(name) && tableBits < eventBits {
			return fmt.Sprintf("column %s holds up to %d bits in the binlog and %d in the table, which is unsigned", strconv.Quote(name), eventBits, tableBits)
		}
	}
	return ""
}

// numericColumns counts the columns of a table map that the source says the signedness of.
func numericColumns(table *replication.TableMapEvent) int {
	numeric := 0
	for i := range table.ColumnType {
		if table.IsNumericColumn(i) {
			numeric++
		}
	}
	return numeric
}

// labelsDiffer reports whether the labels that the binlog holds for an enum or a set are not
// the first of those of the table: a label added at the end leaves the ordinals and the bits
// of the others as they were, and anything else moves them. They are compared by their text
// when both are ASCII: the binlog holds them in the character set of the column and the table
// in UTF-8, which are the same bytes only for ASCII.
func labelsDiffer(binlog, table []string) bool {
	if len(binlog) > len(table) {
		return true
	}
	for i := range binlog {
		if isASCII(binlog[i]) && isASCII(table[i]) && binlog[i] != table[i] {
			return true
		}
	}
	return false
}

func isASCII(text string) bool {
	for i := 0; i < len(text); i++ {
		if text[i] >= 0x80 {
			return false
		}
	}
	return true
}

func signedness(unsigned bool) string {
	if unsigned {
		return "unsigned"
	}
	return "signed"
}

// describeKind names a column type for a message, as "a" or "an" and the type.
func describeKind(kind string) string {
	if kind == "" {
		return "of another type"
	}
	if strings.ContainsRune("aeiou", rune(kind[0])) {
		return "an " + kind
	}
	return "a " + kind
}

// binlogIntegerBits is the width of an integer column of the binlog, from its type.
func binlogIntegerBits(columnType byte) (int, bool) {
	switch columnType {
	case mysql.MYSQL_TYPE_TINY:
		return 8, true
	case mysql.MYSQL_TYPE_SHORT:
		return 16, true
	case mysql.MYSQL_TYPE_INT24:
		return 24, true
	case mysql.MYSQL_TYPE_LONG:
		return 32, true
	case mysql.MYSQL_TYPE_LONGLONG:
		return 64, true
	}
	return 0, false
}

// integerBits is the width of an integer column of the table, from its type.
func integerBits(kind string) (int, bool) {
	switch kind {
	case "tinyint":
		return 8, true
	case "smallint":
		return 16, true
	case "mediumint":
		return 24, true
	case "int", "integer":
		return 32, true
	case "bigint":
		return 64, true
	}
	return 0, false
}

// newBinlogTableMismatchError reports rows of the binlog that the table, as the reader has it,
// cannot decode. The table was altered after them, and nothing makes the table what it was,
// so the error says where that leaves the pipeline: whoever decides that the rows up to the
// change may be left out of the target can move the pipeline past them.
func newBinlogTableMismatchError(endpointID, schema, table, mismatch string) error {
	reason := mismatch + "; the table was altered after this position and its rows cannot be decoded with the table as it is now" +
		"; to go on, reset the position of the pipeline to one after the change, which leaves the rows in between out of the target"
	return &databaseOperationError{operation: "binlog table definition mismatch", class: "table_definition_changed", reason: reason, causeType: "definition", endpointID: endpointID, schema: schema, table: table}
}
