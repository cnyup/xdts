package v1alpha1

import (
	"encoding"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// sizer holds what one call to MessageJSONSize has found out about the types that it walks.
type sizer struct {
	plans map[reflect.Type]*structPlan

	timestamp, sqlValue, stringGroup, mapOfStrings, mapOfSQLValues reflect.Type
	byteType, marshaler, textMarshaler                             reflect.Type
}

// structPlan is the fields of a struct type that the JSON of a message has, and what their names add.
type structPlan struct {
	fields []fieldPlan
	ok     bool
}

type fieldPlan struct {
	index int
	// nameSize is the size of the name as a JSON string, and of the colon after it.
	nameSize int
	omitZero bool
}

// plan reads the fields of a struct type as jsonValue does: those that are exported and are not
// left out with a tag of "-", under the name in the tag or, without one, the name of the field.
func (s *sizer) plan(t reflect.Type) *structPlan {
	if plan, found := s.plans[t]; found {
		return plan
	}
	plan := &structPlan{ok: true}
	names := make(map[string]bool, t.NumField())
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = field.Name
		}
		size, valid := stringSize(name)
		// A name that two fields have is one key of the tree that jsonValue builds, and the later field
		// wins, so what is counted here would not be what is written.
		if !valid || names[name] {
			plan.ok = false
			break
		}
		names[name] = true
		plan.fields = append(plan.fields, fieldPlan{index: i, nameSize: size + 1, omitZero: omitZeroMessageJSONField(t, name)})
	}
	if s.plans == nil {
		s.plans = make(map[reflect.Type]*structPlan)
	}
	s.plans[t] = plan
	return plan
}

// value is the size of what jsonValue makes of the value, once it is encoded.
func (s *sizer) value(v reflect.Value) (int, bool) {
	if !v.IsValid() {
		return len("null"), true
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return len("null"), true
		}
		if v.Kind() == reflect.Pointer {
			switch v.Type() {
			case s.timestamp:
				return timestampSize(v.Interface().(*timestamppb.Timestamp))
			case s.sqlValue:
				return s.sqlValueSize(v.Interface().(*SQLValue), 0)
			case s.stringGroup:
				return stringsSize(v.Interface().(*StringGroup).Values)
			}
		}
		return s.value(v.Elem())
	case reflect.Struct:
		plan := s.plan(v.Type())
		if !plan.ok {
			return 0, false
		}
		total := 2
		for _, field := range plan.fields {
			value := v.Field(field.index)
			if field.omitZero && value.IsZero() {
				continue
			}
			size, ok := s.value(value)
			if !ok {
				return 0, false
			}
			if total > 2 {
				total++
			}
			total += field.nameSize + size
		}
		return total, true
	case reflect.Bool:
		if v.Bool() {
			return len("true"), true
		}
		return len("false"), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if !s.plainValue(v.Type()) {
			return 0, false
		}
		return intSize(v.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if !s.plainValue(v.Type()) {
			return 0, false
		}
		return uintSize(v.Uint()), true
	case reflect.Float32:
		if !s.plainValue(v.Type()) {
			return 0, false
		}
		return floatSize(v.Float(), 32)
	case reflect.Float64:
		if !s.plainValue(v.Type()) {
			return 0, false
		}
		return floatSize(v.Float(), 64)
	case reflect.String:
		if !s.plainValue(v.Type()) {
			return 0, false
		}
		return stringSize(v.String())
	case reflect.Slice:
		return s.sliceSize(v)
	case reflect.Map:
		return s.mapSize(v)
	default:
		return 0, false
	}
}

// plainValue reports whether a value of the type is written as its kind is, which is the case for
// the types of the language and for every type of the messages. A type that has an encoding of its own
// is not, and its size is the encoder's to say.
func (s *sizer) plainValue(t reflect.Type) bool {
	if t.PkgPath() == "" {
		return true
	}
	return !t.Implements(s.marshaler) && !t.Implements(s.textMarshaler)
}

func (s *sizer) sliceSize(v reflect.Value) (int, bool) {
	elem := v.Type().Elem()
	if elem.Kind() == reflect.Uint8 {
		if elem != s.byteType {
			return 0, false
		}
		if v.IsNil() {
			return len("null"), true
		}
		return base64Size(v.Len()) + 2, true
	}
	total := 2
	count := v.Len()
	for i := range count {
		size, ok := s.value(v.Index(i))
		if !ok {
			return 0, false
		}
		total += size
	}
	return total + max(0, count-1), true
}

func (s *sizer) mapSize(v reflect.Value) (int, bool) {
	if v.Type().Key().Kind() != reflect.String {
		return 0, false
	}
	total, count := 2, 0
	add := func(key string, size int) bool {
		keySize, ok := stringSize(key)
		if !ok {
			return false
		}
		total += keySize + 1 + size
		count++
		return true
	}
	switch v.Type() {
	case s.mapOfStrings:
		for key, item := range v.Interface().(map[string]string) {
			size, ok := stringSize(item)
			if !ok || !add(key, size) {
				return 0, false
			}
		}
	case s.mapOfSQLValues:
		for key, item := range v.Interface().(map[string]*SQLValue) {
			size := len("null")
			if item != nil {
				var ok bool
				if size, ok = s.sqlValueSize(item, 0); !ok {
					return 0, false
				}
			}
			if !add(key, size) {
				return 0, false
			}
		}
	default:
		for it := v.MapRange(); it.Next(); {
			size, ok := s.value(it.Value())
			if !ok || !add(it.Key().String(), size) {
				return 0, false
			}
		}
	}
	return total + max(0, count-1), true
}

// sqlValueSize is the size of what SQLValue.MarshalJSON gives once the encoder has compacted it: the
// value as protojson writes it, under the names of the fields of the schema. It is not given a value
// that Native refuses, nor text that protojson refuses; those are the encoder's to report.
func (s *sizer) sqlValueSize(v *SQLValue, depth int) (int, bool) {
	if v == nil || v.Value == nil || depth > 64 {
		return 0, false
	}
	switch value := v.Value.(type) {
	case *SQLValue_NullValue:
		if !value.NullValue {
			return 0, false
		}
		return len(`{"null_value":true}`), true
	case *SQLValue_SignedValue:
		return len(`{"signed_value":""}`) + intSize(value.SignedValue), true
	case *SQLValue_UnsignedValue:
		return len(`{"unsigned_value":""}`) + uintSize(value.UnsignedValue), true
	case *SQLValue_DecimalValue:
		if !isValidDecimal(value.DecimalValue) {
			return 0, false
		}
		return len(`{"decimal_value":""}`) + len(value.DecimalValue), true
	case *SQLValue_BytesValue:
		return len(`{"bytes_value":""}`) + base64Size(len(value.BytesValue)), true
	case *SQLValue_StringValue:
		size, ok := stringSize(value.StringValue)
		return len(`{"string_value":}`) + size, ok
	case *SQLValue_BoolValue:
		if value.BoolValue {
			return len(`{"bool_value":true}`), true
		}
		return len(`{"bool_value":false}`), true
	case *SQLValue_DoubleValue:
		size, ok := floatSize(value.DoubleValue, 64)
		return len(`{"double_value":}`) + size, ok
	case *SQLValue_TimeValue:
		if value.TimeValue == nil || value.TimeValue.CheckValid() != nil {
			return 0, false
		}
		// protojson writes the fraction of a second in groups of three digits, and none at all for a whole second.
		digits := 0
		switch nanos := value.TimeValue.Nanos; {
		case nanos == 0:
		case nanos%1_000_000 == 0:
			digits = 3
		case nanos%1_000 == 0:
			digits = 6
		default:
			digits = 9
		}
		if digits > 0 {
			digits++
		}
		return len(`{"time_value":""}`) + len("2006-01-02T15:04:05") + digits + len("Z"), true
	case *SQLValue_ObjectValue:
		if value.ObjectValue == nil {
			return 0, false
		}
		if len(value.ObjectValue.Fields) == 0 {
			return len(`{"object_value":{}}`), true
		}
		total, count := 2, 0
		for key, item := range value.ObjectValue.Fields {
			keySize, ok := stringSize(key)
			if !ok {
				return 0, false
			}
			size, ok := s.sqlValueSize(item, depth+1)
			if !ok {
				return 0, false
			}
			total += keySize + 1 + size
			count++
		}
		return len(`{"object_value":{"fields":}}`) + total + count - 1, true
	case *SQLValue_ListValue:
		if value.ListValue == nil {
			return 0, false
		}
		if len(value.ListValue.Values) == 0 {
			return len(`{"list_value":{}}`), true
		}
		total := 2
		for _, item := range value.ListValue.Values {
			size, ok := s.sqlValueSize(item, depth+1)
			if !ok {
				return 0, false
			}
			total += size
		}
		return len(`{"list_value":{"values":}}`) + total + len(value.ListValue.Values) - 1, true
	default:
		return 0, false
	}
}

// timestampSize is the size of a timestamp as jsonValue writes it, in RFC 3339 with the nanoseconds
// that it has and no trailing zeros.
func timestampSize(ts *timestamppb.Timestamp) (int, bool) {
	if ts.CheckValid() != nil {
		return 0, false
	}
	size := len(`""`) + len("2006-01-02T15:04:05") + len("Z")
	if nanos := ts.Nanos; nanos != 0 {
		digits := 9
		for nanos%10 == 0 {
			nanos /= 10
			digits--
		}
		size += 1 + digits
	}
	return size, true
}

// stringsSize is the size of a list of strings. A list that is nil is null, which is how the encoder
// writes it, and is not an empty list.
func stringsSize(values []string) (int, bool) {
	if values == nil {
		return len("null"), true
	}
	total := 2
	for _, value := range values {
		size, ok := stringSize(value)
		if !ok {
			return 0, false
		}
		total += size
	}
	return total + max(0, len(values)-1), true
}

// stringSize counts JSON quotes and escapes, including HTML escapes. Invalid UTF-8 returns
// ok=false.
func stringSize(s string) (int, bool) {
	size := 2
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			switch {
			case b == '"' || b == '\\' || b == '\n' || b == '\r' || b == '\t' || b == '\b' || b == '\f':
				size += 2
			case b < 0x20 || b == '<' || b == '>' || b == '&':
				size += 6
			default:
				size++
			}
			i++
			continue
		}
		r, width := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && width == 1 {
			return 0, false
		}
		if r == '\u2028' || r == '\u2029' {
			size += 6
		} else {
			size += width
		}
		i += width
	}
	return size, true
}

// intSize is the number of characters of the decimal form of n, with its sign.
func intSize(n int64) int {
	if n < 0 {
		return 1 + uintSize(-uint64(n))
	}
	return uintSize(uint64(n))
}

// uintSize is the number of digits of n.
func uintSize(n uint64) int {
	size := 1
	for ; n >= 10; n /= 10 {
		size++
	}
	return size
}

// base64Size is the number of characters of n bytes in standard base64, padding included.
func base64Size(n int) int { return (n + 2) / 3 * 4 }

// floatSize is the number of characters that the encoder writes for a finite number, which is the
// shortest form that reads back as the same number, in the notation with an exponent below 1e-6
// and from 1e21 up. ok is false for the numbers that it refuses.
func floatSize(f float64, bits int) (int, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	format := byte('f')
	if abs := math.Abs(f); abs != 0 {
		if bits == 64 && (abs < 1e-6 || abs >= 1e21) || bits == 32 && (float32(abs) < 1e-6 || float32(abs) >= 1e21) {
			format = 'e'
		}
	}
	var buffer [32]byte
	text := strconv.AppendFloat(buffer[:0], f, format, -1, bits)
	size := len(text)
	// An exponent of e-09 is written as e-9.
	if format == 'e' && size >= 4 && text[size-4] == 'e' && text[size-3] == '-' && text[size-2] == '0' {
		size--
	}
	return size, true
}

// MessageJSONSize computes the exact MarshalMessageJSON length without allocating an encoded
// copy. If ok is false, callers must use the encoder to obtain the length or error.
func MessageJSONSize(message proto.Message) (size int, ok bool) {
	if message == nil {
		return len("null"), true
	}
	s := newSizer()
	return s.value(reflect.ValueOf(message))
}

func newSizer() *sizer {
	return &sizer{
		timestamp:      reflect.TypeFor[*timestamppb.Timestamp](),
		sqlValue:       reflect.TypeFor[*SQLValue](),
		stringGroup:    reflect.TypeFor[*StringGroup](),
		mapOfStrings:   reflect.TypeFor[map[string]string](),
		mapOfSQLValues: reflect.TypeFor[map[string]*SQLValue](),
		byteType:       reflect.TypeFor[byte](),
		marshaler:      reflect.TypeFor[json.Marshaler](),
		textMarshaler:  reflect.TypeFor[encoding.TextMarshaler](),
	}
}
