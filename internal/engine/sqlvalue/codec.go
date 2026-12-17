// Package sqlvalue compiles MySQL column definitions and converts values between
// SQL, binlog and transport representations without owning database connections.
package sqlvalue

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"

	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// Codec is stateless and can be shared by independent script and pipeline workers.
type Codec struct{}

// IntegerBits preserves the bit pattern of a signed or unsigned integer.
func (Codec) IntegerBits(value any) (uint64, bool) {
	if typed, ok := value.(*valuev1alpha1.SQLValue); ok {
		var err error
		value, err = typed.Native()
		if err != nil {
			return 0, false
		}
	}

	if value == nil {
		return 0, false
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return uint64(v.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint(), true
	}
	return 0, false
}

// Normalize decodes a transport value for SQL binding without changing exact numbers.
func (Codec) Normalize(value any, columnType string) (any, error) {
	if typed, ok := value.(*valuev1alpha1.SQLValue); ok {
		var err error
		value, err = typed.Native()
		if err != nil {
			return nil, err
		}
	}

	if columnType == "year" {
		return mysqlYearValue(value)
	}
	if columnType == "bit" {
		return mysqlBitValue(value)
	}
	if columnType == "set" && value != nil {
		if _, text := value.(string); !text {
			return mysqlBitValue(value)
		}
	}
	if value == nil {
		return nil, nil
	}
	if columnType == "binary" {
		switch v := value.(type) {
		case []byte:
			return v, nil
		case string:
			return base64.StdEncoding.DecodeString(v)
		}
	}
	switch v := value.(type) {
	case json.Number:
		return string(v), nil
	default:
		return value, nil
	}
}

// ConvertTarget applies explicit source and target categories to a scalar value.
func (c Codec) ConvertTarget(value any, sourceType, targetType string) (any, error) {
	value, err := c.Normalize(value, sourceType)
	if err != nil {
		return nil, errors.New("source column value cannot be decoded")
	}
	if value == nil {
		return nil, nil
	}
	var text string
	switch typed := value.(type) {
	case string:
		text = typed
	case []byte:
		text = string(typed)
	case bool:
		if typed {
			text = "1"
		} else {
			text = "0"
		}
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		text = fmt.Sprint(typed)
	case float32:
		text = strconv.FormatFloat(float64(typed), 'g', -1, 32)
	case float64:
		text = strconv.FormatFloat(typed, 'g', -1, 64)
	default:
		return nil, errors.New("unsupported target column conversion")
	}
	switch targetType {
	case "year":
		return mysqlYearValue(text)
	case "bit":
		return mysqlBitValue(text)
	case "set":
		if bits, ok := value.(uint64); ok {
			return bits, nil
		}
		return text, nil
	case "binary":
		return []byte(text), nil
	case "number":
		if !json.Valid([]byte(text)) {
			return nil, errors.New("target number conversion is invalid")
		}
		var number any
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		if decoder.Decode(&number) != nil {
			return nil, errors.New("target number conversion is invalid")
		}
		parsed, ok := number.(json.Number)
		if !ok {
			return nil, errors.New("target number conversion is invalid")
		}
		return parsed, nil
	default:
		if !utf8.ValidString(text) {
			return nil, errors.New("target text conversion would lose binary data")
		}
		return text, nil
	}
}

// Category classifies a SQL type for transport encoding and target conversion.
func Category(dataType string) string {
	switch strings.ToLower(dataType) {
	case "year":
		return "year"
	case "bit":
		return "bit"
	case "enum", "set":
		return strings.ToLower(dataType)
	case "blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary", "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection":
		return "binary"
	case "bigint", "int", "integer", "smallint", "tinyint", "mediumint", "decimal", "numeric", "float", "double", "real":
		return "number"
	default:
		return "string"
	}
}

func mysqlYearValue(value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	if bytes, ok := value.([]byte); ok {
		value = string(bytes)
	}
	year, err := strconv.ParseInt(fmt.Sprint(value), 10, 64)
	if err != nil || (year != 0 && (year < 1901 || year > 2155)) {
		return nil, errors.New("invalid mysql year value")
	}
	// YEAR treats the string "0" as 2000, but the integer 0 as 0000. Recreate
	// an integer after JSON/SQLite restoration too, rather than binding decimal text.
	return year, nil
}

func mysqlBitValue(value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	if bytes, ok := value.([]byte); ok {
		if len(bytes) > 8 {
			return nil, errors.New("invalid mysql bit width")
		}
		var padded [8]byte
		copy(padded[8-len(bytes):], bytes)
		return binary.BigEndian.Uint64(padded[:]), nil
	}
	bits, err := strconv.ParseUint(fmt.Sprint(value), 10, 64)
	if err != nil {
		return nil, errors.New("invalid mysql bit value")
	}
	return bits, nil
}
