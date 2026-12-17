package engine

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// verifyFamily returns the value family of a column of the given SQL data type. Rows of the two sides of a
// consistency check are compared by the text that their values render to within a family, so a column that is
// an int on one side and a bigint on the other, or a decimal of another scale, still compares equal when the
// values are. Columns of different families do not compare, see verifyFamilyDiffers.
func verifyFamily(dataType string) string {
	switch strings.ToLower(dataType) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "decimal", "numeric", "dec", "fixed", "bit", "year", "bool", "boolean":
		return runtimev1alpha1.VerifyFamilyNumber
	case "float", "double", "real":
		return runtimev1alpha1.VerifyFamilyFloat
	case "date", "datetime", "timestamp", "time":
		return runtimev1alpha1.VerifyFamilyTime
	case "blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary", "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection":
		return runtimev1alpha1.VerifyFamilyBinary
	default:
		return runtimev1alpha1.VerifyFamilyText
	}
}

// maxVerifyValue is the longest value that a check reads: a longer one cannot be hashed without holding it, and
// the table it is in is reported as incomplete.
const maxVerifyValue = 8 << 20

// canonicalValue renders a value as the text that rows are compared by. Two values of one family that are the
// same render to the same text whatever the type they were declared with, and values that differ render
// differently: a NULL and an empty string, 0 and an empty string, the text "1" and the number 1. Strings carry
// their length, so that the texts of a row can be joined without two rows being the same.
func canonicalValue(family string, value *valuev1alpha1.SQLValue) string {
	if value == nil || value.IsNull() || value.GetValue() == nil {
		return "N"
	}
	switch family {
	case runtimev1alpha1.VerifyFamilyNumber:
		return canonicalNumber(value)
	case runtimev1alpha1.VerifyFamilyFloat:
		return canonicalFloat(value)
	case runtimev1alpha1.VerifyFamilyTime:
		return canonicalTime(value)
	case runtimev1alpha1.VerifyFamilyBinary:
		return "b" + hex.EncodeToString(valueBytes(value))
	default:
		return canonicalText(value)
	}
}

func canonicalText(value *valuev1alpha1.SQLValue) string {
	text := valueText(value)
	return "s" + strconv.Itoa(len(text)) + ":" + text
}

// valueText is the text of a value as a string column holds it.
func valueText(value *valuev1alpha1.SQLValue) string {
	switch v := value.GetValue().(type) {
	case *valuev1alpha1.SQLValue_StringValue:
		return v.StringValue
	case *valuev1alpha1.SQLValue_BytesValue:
		return string(v.BytesValue)
	case *valuev1alpha1.SQLValue_SignedValue:
		return strconv.FormatInt(v.SignedValue, 10)
	case *valuev1alpha1.SQLValue_UnsignedValue:
		return strconv.FormatUint(v.UnsignedValue, 10)
	case *valuev1alpha1.SQLValue_DecimalValue:
		return v.DecimalValue
	case *valuev1alpha1.SQLValue_BoolValue:
		if v.BoolValue {
			return "1"
		}
		return "0"
	case *valuev1alpha1.SQLValue_DoubleValue:
		return strconv.FormatFloat(v.DoubleValue, 'g', -1, 64)
	case *valuev1alpha1.SQLValue_TimeValue:
		return v.TimeValue.AsTime().UTC().Format("2006-01-02 15:04:05.999999999")
	}
	return ""
}

func valueBytes(value *valuev1alpha1.SQLValue) []byte {
	if v, ok := value.GetValue().(*valuev1alpha1.SQLValue_BytesValue); ok {
		return v.BytesValue
	}
	return []byte(valueText(value))
}

// canonicalNumber renders integers, decimals and booleans as n followed by the decimal text without the zeros
// that do not count: 5, 5.0 and 5.00 are all n5.
func canonicalNumber(value *valuev1alpha1.SQLValue) string {
	text := valueText(value)
	if normalized, ok := normalizeDecimal(text); ok {
		return "n" + normalized
	}
	if number, err := strconv.ParseFloat(strings.TrimSpace(text), 64); err == nil && !math.IsInf(number, 0) && !math.IsNaN(number) {
		if normalized, ok := normalizeDecimal(strconv.FormatFloat(number, 'f', -1, 64)); ok {
			return "n" + normalized
		}
	}
	// Something that is no number in a number column, such as the text of a script. It stays apart from numbers.
	return "x" + strconv.Itoa(len(text)) + ":" + text
}

// normalizeDecimal returns the decimal text without a plus sign, leading zeros of the integer part, trailing
// zeros of the fraction, a negative zero, or a point with nothing after it. It reports false for text that is
// not plain decimal notation.
func normalizeDecimal(text string) (string, bool) {
	text = strings.TrimSpace(text)
	negative := false
	switch {
	case strings.HasPrefix(text, "-"):
		negative, text = true, text[1:]
	case strings.HasPrefix(text, "+"):
		text = text[1:]
	}
	integer, fraction, _ := strings.Cut(text, ".")
	if integer == "" && fraction == "" {
		return "", false
	}
	for _, part := range []string{integer, fraction} {
		for i := range len(part) {
			if part[i] < '0' || part[i] > '9' {
				return "", false
			}
		}
	}
	integer = strings.TrimLeft(integer, "0")
	if integer == "" {
		integer = "0"
	}
	fraction = strings.TrimRight(fraction, "0")
	result := integer
	if fraction != "" {
		result += "." + fraction
	}
	if negative && result != "0" {
		result = "-" + result
	}
	return result, true
}

// canonicalFloat renders a floating point value as f followed by its shortest text.
func canonicalFloat(value *valuev1alpha1.SQLValue) string {
	var number float64
	switch v := value.GetValue().(type) {
	case *valuev1alpha1.SQLValue_DoubleValue:
		number = v.DoubleValue
	case *valuev1alpha1.SQLValue_SignedValue:
		number = float64(v.SignedValue)
	case *valuev1alpha1.SQLValue_UnsignedValue:
		number = float64(v.UnsignedValue)
	default:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(valueText(value)), 64)
		if err != nil || math.IsInf(parsed, 0) || math.IsNaN(parsed) {
			text := valueText(value)
			return "x" + strconv.Itoa(len(text)) + ":" + text
		}
		number = parsed
	}
	if number == 0 {
		// A negative zero is the same value.
		return "f0"
	}
	return "f" + strconv.FormatFloat(number, 'g', -1, 64)
}

// canonicalTime renders a date or time as t followed by its text with the zeros that do not count dropped from
// the fraction of the second, and a date given the time of its midnight, so that a date column and a
// datetime column of the same day agree.
func canonicalTime(value *valuev1alpha1.SQLValue) string {
	text := strings.TrimSpace(valueText(value))
	if len(text) == 10 && text[4] == '-' && text[7] == '-' {
		text += " 00:00:00"
	}
	if point := strings.IndexByte(text, '.'); point >= 0 {
		end := len(text)
		for end > point+1 && text[end-1] == '0' {
			end--
		}
		if end == point+1 {
			end = point
		}
		text = text[:end]
	}
	return "t" + text
}

// rowText returns the text of a value as a person reads it in a key: what the key command takes in, and what is
// shown to name a row. A value that is not text is shown in hexadecimal.
func rowText(value *valuev1alpha1.SQLValue, family string) string {
	var text string
	switch {
	case value == nil || value.IsNull() || value.GetValue() == nil:
		return "NULL"
	case family == runtimev1alpha1.VerifyFamilyBinary:
		text = "0x" + hex.EncodeToString(valueBytes(value))
	case family == runtimev1alpha1.VerifyFamilyNumber:
		text = valueText(value)
		if normalized, ok := normalizeDecimal(text); ok {
			text = normalized
		}
	default:
		text = valueText(value)
	}
	return truncateText(text, runtimev1alpha1.MaxVerifyKeyValue)
}

// truncateText cuts text to at most limit bytes without cutting a character in two.
func truncateText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}
