package sqlvalue

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	metav1 "xdts.io/mysql/proto/meta/v1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// Table owns ordered column definitions. Build it in one execution context,
// then read it without concurrent mutation. Accessors return independent metadata.
type Table struct {
	columns, keys []string
	types         map[string]string
	details       map[string]mysqlColumn
}

// Columns returns an independent ordered column list.
func (m *Table) Columns() []string { return append([]string(nil), m.columns...) }

// Column returns the name of the column at the given position, counted from 0, or "" when the
// table has no column there.
func (m *Table) Column(index int) string {
	if index < 0 || index >= len(m.columns) {
		return ""
	}
	return m.columns[index]
}

// Keys returns independent primary-key metadata.
func (m *Table) Keys() []string { return append([]string(nil), m.keys...) }

// Types returns independent transport categories.
func (m *Table) Types() map[string]string { return maps.Clone(m.types) }

// DataType returns the lower-case SQL data type of a column, or "" if unknown.
func (m *Table) DataType(name string) string { return m.details[name].dataType }

// Unsigned reports whether an integer column is declared UNSIGNED.
func (m *Table) Unsigned(name string) bool { return m.details[name].unsigned }

// Labels returns the labels of an ENUM or SET column in the order of their ordinals, or nil
// for any other column. The slice is the caller's own.
func (m *Table) Labels(name string) []string { return slices.Clone(m.details[name].labels) }

// Signature describes the SQL definition of a column (type, signedness and
// enum/set labels) so callers can detect that a column was altered.
func (m *Table) Signature(name string) string {
	column := m.details[name]
	signature := column.dataType
	if column.unsigned {
		signature += " unsigned"
	}
	if len(column.labels) > 0 {
		signature += "(" + strings.Join(column.labels, "\x00") + ")"
	}
	return signature
}

// LearnDatabaseType fills a previously unknown column type from SQL result metadata.
func (m *Table) LearnDatabaseType(name, dataType string) {
	if _, complete := m.details[name]; !complete {
		m.details[name] = mysqlColumn{dataType: strings.ToLower(dataType)}
	}
}

// MySQL's optional binlog metadata is unavailable on older servers and may be
// MINIMAL on newer ones. Keep authoritative column definitions from SQL for the
// signedness and ordinal values that cannot be recovered from row events alone.
type mysqlColumn struct {
	dataType string
	unsigned bool
	bits     uint
	labels   []string
	// charset is the character set of a text column, lower case, or "" when it is not known.
	charset string
}

// SetCharset records the character set of a text column. The binlog carries the bytes
// of a text value as the table stores them, in that character set.
func (m *Table) SetCharset(name, charset string) {
	column, ok := m.details[name]
	if !ok {
		return
	}
	column.charset = strings.ToLower(charset)
	m.details[name] = column
}

// MalformedTextError says that the text of a column of a Unicode character set that is not
// ASCII-compatible is not well formed in that character set. It names the column and the
// character set, and never holds the text.
type MalformedTextError struct {
	Column  string
	Charset string
}

// Error describes the column and its character set, without the value.
func (e *MalformedTextError) Error() string {
	return "column " + strconv.Quote(e.Column) + " (character set " + e.Charset + ") holds text that is not well formed"
}

// decodeWide turns the text of a column of a wide character set into UTF-8. The binlog
// hands over the bytes a table stores, and for these character sets they are not text a
// target can take: the bytes of "AB" in UTF-16 are NUL, A, NUL and B, which are valid
// UTF-8 for something else altogether. Any other value is returned as it is.
func (m *Table) decodeWide(name string, value any) (any, error) {
	charset := m.details[name].charset
	if m.types[name] != "string" || !wideCharset(charset) {
		return value, nil
	}
	var raw []byte
	switch text := value.(type) {
	case string:
		raw = []byte(text)
	case []byte:
		raw = text
	default:
		return value, nil
	}
	text, ok := decodeWideText(charset, raw)
	if !ok {
		return nil, &MalformedTextError{Column: name, Charset: charset}
	}
	return text, nil
}

// AddColumn compiles a SQL definition and appends its category and primary-key metadata.
func (m *Table) AddColumn(name, key, dataType, definition string) error {
	column := mysqlColumn{dataType: strings.ToLower(dataType)}
	column.unsigned = strings.Contains(strings.ToLower(definition), "unsigned")
	if column.dataType == "enum" || column.dataType == "set" {
		var err error
		column.labels, err = parseMySQLLabels(definition, column.dataType)
		if err != nil {
			return err
		}
	}
	m.addColumn(name, column)
	if key == "PRI" {
		m.keys = append(m.keys, name)
	}
	return nil
}

func (m *Table) addColumn(name string, column mysqlColumn) {
	switch column.dataType {
	case "tinyint":
		column.bits = 8
	case "smallint":
		column.bits = 16
	case "mediumint":
		column.bits = 24
	case "int", "integer":
		column.bits = 32
	case "bigint", "bit":
		column.bits = 64
	}
	if m.types == nil {
		m.types = make(map[string]string)
	}
	if m.details == nil {
		m.details = make(map[string]mysqlColumn)
	}
	m.columns = append(m.columns, name)
	m.types[name] = Category(column.dataType)
	m.details[name] = column
}

// DecodeSQL restores an SQL result cell to its lossless transport representation.
func (m *Table) DecodeSQL(name string, value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	column := m.details[name]
	if column.dataType == "enum" || column.dataType == "set" {
		if _, ordinal := (Codec{}).IntegerBits(value); ordinal {
			return m.DecodeBinlog(name, value)
		}
	}
	if column.dataType == "year" || m.types[name] == "year" {
		return mysqlYearValue(value)
	}
	if column.dataType == "bit" || m.types[name] == "bit" {
		return mysqlBitValue(value)
	}
	if bytes, ok := value.([]byte); ok {
		if m.types[name] == "binary" {
			return base64.StdEncoding.EncodeToString(bytes), nil
		}
		return string(bytes), nil
	}
	return value, nil
}

// DecodeBinlog interprets row values using authoritative SQL signedness and enum/set labels.
func (m *Table) DecodeBinlog(name string, value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	column := m.details[name]
	if column.dataType == "year" || m.types[name] == "year" {
		return mysqlYearValue(value)
	}
	if bits, ok := (Codec{}).IntegerBits(value); ok {
		switch column.dataType {
		case "enum":
			if bits == 0 {
				return nil, errors.New("mysql invalid enum ordinal zero cannot be synchronized")
			}
			if bits > uint64(len(column.labels)) {
				return nil, errors.New("mysql enum ordinal exceeds column definition")
			}
			return column.labels[bits-1], nil
		case "set":
			if len(column.labels) < 64 && bits>>uint(len(column.labels)) != 0 {
				return nil, errors.New("mysql set mask exceeds column definition")
			}
			var labels []string
			for index, label := range column.labels {
				if bits&(uint64(1)<<uint(index)) != 0 {
					if label == "" {
						// The empty label and an empty set have identical text.
						// Use a numeric MySQL parameter to retain membership.
						return bits, nil
					}
					labels = append(labels, label)
				}
			}
			return strings.Join(labels, ","), nil
		case "bit":
			return bits, nil
		}
		if column.unsigned && column.bits != 0 {
			if column.bits < 64 {
				bits &= (uint64(1) << column.bits) - 1
			}
			return strconv.FormatUint(bits, 10), nil
		}
	}
	if text, ok := value.(string); ok && m.types[name] == "binary" {
		return base64.StdEncoding.EncodeToString([]byte(text)), nil
	}
	value, err := m.decodeWide(name, value)
	if err != nil {
		return nil, err
	}
	return m.DecodeSQL(name, value)
}

// Projection selects enum/set ordinals so ambiguous textual values retain their identity.
func (m *Table) Projection(names []string) (string, error) {
	columns := make([]string, len(names))
	for i, name := range names {
		quoted, err := QuoteColumn(name)
		if err != nil {
			return "", err
		}
		columns[i] = quoted
		kind := m.details[name].dataType
		if kind == "enum" || kind == "set" {
			columns[i] = "CAST(" + quoted + " AS UNSIGNED) AS " + quoted
		}
	}
	return strings.Join(columns, ","), nil
}

// ColumnCount reports the number of authoritative ordered columns without copying metadata.
func (m *Table) ColumnCount() int { return len(m.columns) }

// DecodeSQLRow decodes a scanned row into a fresh value map using one compiled definition.
func (m *Table) DecodeSQLRow(names []string, values []any) (map[string]*valuev1alpha1.SQLValue, error) {
	result := make(map[string]any, len(names))
	for i, name := range names {
		value, err := m.DecodeSQL(name, values[i])
		if err != nil {
			return nil, err
		}
		result[name] = value
	}
	return valuev1alpha1.SQLRow(result, m.types)
}

// DecodeBinlogRow maps available row columns while preserving omitted MINIMAL images.
func (m *Table) DecodeBinlogRow(values []any, skippedColumns []int) (map[string]*valuev1alpha1.SQLValue, error) {
	result := make(map[string]any, len(m.columns))
	skipped := make(map[int]bool, len(skippedColumns))
	for _, index := range skippedColumns {
		skipped[index] = true
	}
	for i, value := range values {
		if i >= len(m.columns) || skipped[i] {
			continue
		}
		name := m.columns[i]
		decoded, err := m.DecodeBinlog(name, value)
		if err != nil {
			return nil, err
		}
		result[name] = decoded
	}
	return valuev1alpha1.SQLRow(result, m.types)
}

// NewTable copies known transport categories before SQL definitions are available.
func NewTable(types map[string]string) *Table {
	return &Table{types: maps.Clone(types), details: make(map[string]mysqlColumn)}
}

// wideCharset reports whether text of the character set is not ASCII-compatible: UTF-16,
// UTF-32 and UCS-2 keep every character in units of two or four bytes.
func wideCharset(charset string) bool {
	switch charset {
	case "ucs2", "utf16", "utf16le", "utf32":
		return true
	}
	return false
}

// decodeWideText turns the bytes of text in a wide character set into UTF-8. ok is false when
// the bytes are not well formed in it: a unit cut short, a surrogate without its pair, a
// code point that does not exist.
func decodeWideText(charset string, raw []byte) (text string, ok bool) {
	var decoded strings.Builder
	switch charset {
	case "ucs2", "utf16", "utf16le":
		if len(raw)%2 != 0 {
			return "", false
		}
		var order binary.ByteOrder = binary.BigEndian
		if charset == "utf16le" {
			order = binary.LittleEndian
		}
		for i := 0; i < len(raw); i += 2 {
			unit := rune(order.Uint16(raw[i:]))
			switch {
			case unit >= 0xD800 && unit < 0xDC00 && charset != "ucs2":
				if i+4 > len(raw) {
					return "", false
				}
				low := rune(order.Uint16(raw[i+2:]))
				if low < 0xDC00 || low >= 0xE000 {
					return "", false
				}
				decoded.WriteRune(0x10000 + (unit-0xD800)<<10 + (low - 0xDC00))
				i += 2
			case unit >= 0xD800 && unit < 0xE000:
				return "", false
			default:
				decoded.WriteRune(unit)
			}
		}
	case "utf32":
		if len(raw)%4 != 0 {
			return "", false
		}
		for i := 0; i < len(raw); i += 4 {
			point := rune(binary.BigEndian.Uint32(raw[i:]))
			if !utf8.ValidRune(point) {
				return "", false
			}
			decoded.WriteRune(point)
		}
	default:
		return "", false
	}
	return decoded.String(), true
}

// parseMySQLLabels decodes quoted ENUM or SET labels, including escaped quotes and embedded commas.
func parseMySQLLabels(definition, kind string) ([]string, error) {
	invalid := errors.New("invalid mysql enum or set column definition")
	text := strings.TrimSpace(definition)
	if len(text) < len(kind)+2 || !strings.EqualFold(text[:len(kind)], kind) || text[len(kind)] != '(' || text[len(text)-1] != ')' {
		return nil, invalid
	}
	text = text[len(kind)+1 : len(text)-1]
	var labels []string
	for {
		text = strings.TrimSpace(text)
		if len(text) == 0 || text[0] != '\'' {
			return nil, invalid
		}
		var value strings.Builder
		i, closed := 1, false
		for i < len(text) {
			ch := text[i]
			i++
			if ch == '\'' {
				if i < len(text) && text[i] == '\'' {
					value.WriteByte('\'')
					i++
					continue
				}
				closed = true
				break
			}
			if ch == '\\' {
				if i == len(text) {
					return nil, invalid
				}
				ch = text[i]
				i++
				switch ch {
				case '0':
					ch = 0
				case 'b':
					ch = '\b'
				case 'n':
					ch = '\n'
				case 'r':
					ch = '\r'
				case 't':
					ch = '\t'
				case 'Z':
					ch = 26
				}
			}
			value.WriteByte(ch)
		}
		if !closed {
			return nil, invalid
		}
		labels = append(labels, value.String())
		text = strings.TrimSpace(text[i:])
		if text == "" {
			if (kind == "set" && len(labels) > 64) || (kind == "enum" && len(labels) > 65535) {
				return nil, invalid
			}
			return labels, nil
		}
		if text[0] != ',' {
			return nil, invalid
		}
		text = text[1:]
	}
}

// QuoteColumn validates and quotes one SQL column identifier.
func QuoteColumn(column string) (string, error) {
	if !metav1.ValidIdentifier(column) {
		return "", errors.New("invalid column identifier")
	}
	return "`" + column + "`", nil
}
