package v1alpha1

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (value *SQLValue) nativeValue(depth int) (any, error) {
	if value == nil || value.Value == nil || depth > 64 {
		return nil, errors.New("invalid SQL value")
	}
	switch value := value.Value.(type) {
	case *SQLValue_NullValue:
		if !value.NullValue {
			return nil, errors.New("invalid null SQL value")
		}
		return nil, nil
	case *SQLValue_SignedValue:
		return value.SignedValue, nil
	case *SQLValue_UnsignedValue:
		return value.UnsignedValue, nil
	case *SQLValue_DecimalValue:
		if !isValidDecimal(value.DecimalValue) {
			return nil, errors.New("invalid decimal SQL value")
		}
		return json.Number(value.DecimalValue), nil
	case *SQLValue_BytesValue:
		return append([]byte{}, value.BytesValue...), nil
	case *SQLValue_StringValue:
		return value.StringValue, nil
	case *SQLValue_BoolValue:
		return value.BoolValue, nil
	case *SQLValue_DoubleValue:
		if math.IsInf(value.DoubleValue, 0) || math.IsNaN(value.DoubleValue) {
			return nil, errors.New("non-finite SQL value")
		}
		return value.DoubleValue, nil
	case *SQLValue_TimeValue:
		if value.TimeValue == nil || value.TimeValue.CheckValid() != nil {
			return nil, errors.New("invalid time SQL value")
		}
		return value.TimeValue.AsTime(), nil
	case *SQLValue_ObjectValue:
		if value.ObjectValue == nil {
			return nil, errors.New("invalid object SQL value")
		}
		return fromProtoSQLMap(value.ObjectValue.Fields, depth+1)
	case *SQLValue_ListValue:
		if value.ListValue == nil {
			return nil, errors.New("invalid list SQL value")
		}
		result := make([]any, len(value.ListValue.Values))
		for i, item := range value.ListValue.Values {
			decoded, err := item.nativeValue(depth + 1)
			if err != nil {
				return nil, err
			}
			result[i] = decoded
		}
		return result, nil
	default:
		return nil, errors.New("unsupported SQL value")
	}
}

// Native returns the SQL or script value represented by this message.
func (v *SQLValue) Native() (any, error) { return v.nativeValue(0) }

// MarshalJSON preserves the SQL value alternative in stored Protobuf messages.
func (v *SQLValue) MarshalJSON() ([]byte, error) {
	if _, err := v.Native(); err != nil {
		return nil, err
	}
	return protojson.MarshalOptions{UseProtoNames: true}.Marshal(v)
}

// UnmarshalJSON accepts typed SQL values and ordinary JSON input from configuration forms.
func (v *SQLValue) UnmarshalJSON(data []byte) error {
	var object map[string]json.RawMessage
	if len(bytes.TrimSpace(data)) > 0 && bytes.TrimSpace(data)[0] == '{' {
		if err := json.Unmarshal(data, &object); err != nil {
			return err
		}
		for key := range object {
			descriptor := v.ProtoReflect().Descriptor().Fields()
			for i := range descriptor.Len() {
				field := descriptor.Get(i)
				if key == string(field.Name()) || key == field.JSONName() {
					if err := protojson.Unmarshal(data, v); err != nil {
						return err
					}
					_, err := v.Native()
					return err
				}
			}
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var native any
	if err := decoder.Decode(&native); err != nil {
		return err
	}
	result, err := NewSQLValue(native)
	if err != nil {
		return err
	}
	proto.Reset(v)
	proto.Merge(v, result)
	return nil
}

// IsNull reports an explicit SQL NULL.
func (v *SQLValue) IsNull() bool { return v == nil || v.GetNullValue() }

// SQLRow interprets SQL transport categories before constructing typed values.
func SQLRow(values map[string]any, kinds map[string]string) (map[string]*SQLValue, error) {
	result := make(map[string]*SQLValue, len(values))
	for name, value := range values {
		if text, ok := value.(string); ok {
			switch kinds[name] {
			case "number":
				value = json.Number(text)
			case "binary":
				decoded, err := base64.StdEncoding.Strict().DecodeString(text)
				if err != nil {
					return nil, err
				}
				value = decoded
			}
		}
		encoded, err := NewSQLValue(value)
		if err != nil {
			return nil, err
		}
		result[name] = encoded
	}
	return result, nil
}

func toProtoSQLValue(value any, depth int) (*SQLValue, error) {
	if depth > 64 {
		return nil, errors.New("SQL value nesting exceeds limit")
	}
	out := &SQLValue{}
	switch value := value.(type) {
	case nil:
		out.Value = &SQLValue_NullValue{NullValue: true}
	case json.Number:
		if !isValidDecimal(string(value)) {
			return nil, errors.New("invalid decimal SQL value")
		}
		out.Value = &SQLValue_DecimalValue{DecimalValue: string(value)}
	case time.Time:
		out.Value = &SQLValue_TimeValue{TimeValue: timestamppb.New(value)}
	case map[string]any:
		fields, err := toProtoSQLMap(value, depth+1)
		if err != nil {
			return nil, err
		}
		out.Value = &SQLValue_ObjectValue{ObjectValue: &SQLObject{Fields: fields}}
	default:
		v := reflect.ValueOf(value)
		switch v.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			out.Value = &SQLValue_SignedValue{SignedValue: v.Int()}
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			out.Value = &SQLValue_UnsignedValue{UnsignedValue: v.Uint()}
		case reflect.String:
			out.Value = &SQLValue_StringValue{StringValue: v.String()}
		case reflect.Bool:
			out.Value = &SQLValue_BoolValue{BoolValue: v.Bool()}
		case reflect.Float32, reflect.Float64:
			if math.IsInf(v.Float(), 0) || math.IsNaN(v.Float()) {
				return nil, errors.New("non-finite SQL value")
			}
			out.Value = &SQLValue_DoubleValue{DoubleValue: v.Float()}
		case reflect.Slice:
			if v.Type().Elem().Kind() == reflect.Uint8 {
				data := make([]byte, v.Len())
				for i := range data {
					data[i] = byte(v.Index(i).Uint())
				}
				out.Value = &SQLValue_BytesValue{BytesValue: data}
				break
			}
			items := make([]*SQLValue, v.Len())
			for i := range items {
				item, err := toProtoSQLValue(v.Index(i).Interface(), depth+1)
				if err != nil {
					return nil, err
				}
				items[i] = item
			}
			out.Value = &SQLValue_ListValue{ListValue: &SQLList{Values: items}}
		default:
			return nil, fmt.Errorf("unsupported SQL value type %T", value)
		}
	}
	return out, nil
}

func isValidDecimal(value string) bool {
	if len(value) == 0 || len(value) > 4096 {
		return false
	}
	first, last := value[0], value[len(value)-1]
	// json.Number uses JSON numeric grammar; this validates the decimal lexeme
	// only, without serializing any message or losing precision to float64.
	return (first == '-' || first >= '0' && first <= '9') && last >= '0' && last <= '9' && json.Valid([]byte(value))
}

func toProtoSQLMap(values map[string]any, depth int) (map[string]*SQLValue, error) {
	if values == nil {
		return nil, nil
	}
	result := make(map[string]*SQLValue, len(values))
	for key, value := range values {
		encoded, err := toProtoSQLValue(value, depth)
		if err != nil {
			return nil, err
		}
		result[key] = encoded
	}
	return result, nil
}

func fromProtoSQLMap(values map[string]*SQLValue, depth int) (map[string]any, error) {
	if values == nil {
		return nil, nil
	}
	result := make(map[string]any, len(values))
	for key, value := range values {
		decoded, err := value.nativeValue(depth)
		if err != nil {
			return nil, err
		}
		result[key] = decoded
	}
	return result, nil
}

// NewSQLValue converts a driver or script value to a precise Protobuf SQL value.
func NewSQLValue(value any) (*SQLValue, error) { return toProtoSQLValue(value, 0) }

// SQLMap encodes a row without converting integers to floating point.
func SQLMap(values map[string]any) (map[string]*SQLValue, error) { return toProtoSQLMap(values, 0) }

// NativeMap converts a typed row for driver or script consumption.
func NativeMap(values map[string]*SQLValue) (map[string]any, error) {
	return fromProtoSQLMap(values, 0)
}
