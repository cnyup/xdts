package v1alpha1

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// JSONOptions controls the JSON boundary representation of generated messages.
type JSONOptions struct {
	// NativeSQL emits and reads ordinary JSON values for SQLValue fields.
	NativeSQL bool
	// OmitEmpty identifies fields whose empty values should be omitted.
	OmitEmpty func(protoreflect.FieldDescriptor) bool
	// RawJSON identifies bytes fields projected as their original JSON value.
	RawJSON func(protoreflect.FieldDescriptor) bool
}

// Marshal projects a generated message to JSON numbers, RFC3339 timestamps and arrays.
func (o JSONOptions) Marshal(message proto.Message) ([]byte, error) {
	value, err := o.jsonValue(reflect.ValueOf(message))
	if err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func (o JSONOptions) jsonValue(value reflect.Value) (any, error) {
	if !value.IsValid() || (value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface) && value.IsNil() {
		return nil, nil
	}
	if value.CanInterface() {
		switch item := value.Interface().(type) {
		case *timestamppb.Timestamp:
			if err := item.CheckValid(); err != nil {
				return nil, err
			}
			return item.AsTime().Format(time.RFC3339Nano), nil
		case *SQLValue:
			if o.NativeSQL {
				return item.Native()
			}
			body, err := item.MarshalJSON()
			return json.RawMessage(body), err
		case *StringGroup:
			return item.Values, nil
		}
	}
	switch value.Kind() {
	case reflect.Pointer, reflect.Interface:
		return o.jsonValue(value.Elem())
	case reflect.Struct:
		result := make(map[string]any)
		var fields protoreflect.FieldDescriptors
		if (o.OmitEmpty != nil || o.RawJSON != nil) && value.CanAddr() {
			if message, ok := value.Addr().Interface().(proto.Message); ok {
				fields = message.ProtoReflect().Descriptor().Fields()
			}
		}
		for i := range value.NumField() {
			field := value.Type().Field(i)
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
			if omitZeroMessageJSONField(value.Type(), name) && value.Field(i).IsZero() {
				continue
			}
			if fields != nil {
				descriptor := fields.ByName(protoreflect.Name(name))
				if descriptor != nil && o.OmitEmpty != nil && o.OmitEmpty(descriptor) && isEmptyJSONValue(value.Field(i)) {
					continue
				}
				if descriptor != nil && o.RawJSON != nil && o.RawJSON(descriptor) {
					if value.Field(i).Type() != reflect.TypeFor[[]byte]() {
						return nil, errors.New("raw JSON field must contain bytes")
					}
					raw := value.Field(i).Bytes()
					if len(raw) > 0 && !json.Valid(raw) {
						return nil, errors.New("invalid raw JSON field")
					}
					result[name] = json.RawMessage(raw)
					continue
				}
			}
			item, err := o.jsonValue(value.Field(i))
			if err != nil {
				return nil, err
			}
			result[name] = item
		}
		return result, nil
	case reflect.Slice:
		if value.Type().Elem().Kind() == reflect.Uint8 {
			return value.Interface(), nil
		}
		result := make([]any, value.Len())
		for i := range value.Len() {
			item, err := o.jsonValue(value.Index(i))
			if err != nil {
				return nil, err
			}
			result[i] = item
		}
		return result, nil
	case reflect.Map:
		result := make(map[string]any, value.Len())
		for it := value.MapRange(); it.Next(); {
			item, err := o.jsonValue(it.Value())
			if err != nil {
				return nil, err
			}
			result[it.Key().String()] = item
		}
		return result, nil
	default:
		return value.Interface(), nil
	}
}

// Unmarshal decodes generated messages and rejects unknown fields.
func (o JSONOptions) Unmarshal(data []byte, message proto.Message) error {
	return o.decodeJSONValue(data, reflect.ValueOf(message).Elem())
}

func (o JSONOptions) decodeJSONValue(data []byte, destination reflect.Value) error {
	if destination.Kind() == reflect.Pointer {
		if destination.Type() == reflect.TypeFor[*SQLValue]() {
			if o.NativeSQL {
				decoder := json.NewDecoder(bytes.NewReader(data))
				decoder.UseNumber()
				var native any
				if err := decoder.Decode(&native); err != nil {
					return err
				}
				value, err := NewSQLValue(native)
				if err != nil {
					return err
				}
				destination.Set(reflect.ValueOf(value))
				return nil
			}
			destination.Set(reflect.New(destination.Type().Elem()))
			return destination.Interface().(*SQLValue).UnmarshalJSON(data)
		}
		if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
			destination.SetZero()
			return nil
		}
		destination.Set(reflect.New(destination.Type().Elem()))
		if timestamp, ok := destination.Interface().(*timestamppb.Timestamp); ok {
			var instant time.Time
			if err := json.Unmarshal(data, &instant); err != nil {
				return err
			}
			parsed := timestamppb.New(instant)
			if err := parsed.CheckValid(); err != nil {
				return err
			}
			proto.Merge(timestamp, parsed)
			return nil
		}
		if value, ok := destination.Interface().(*SQLValue); ok {
			return value.UnmarshalJSON(data)
		}
		if group, ok := destination.Interface().(*StringGroup); ok {
			return json.Unmarshal(data, &group.Values)
		}
		return o.decodeJSONValue(data, destination.Elem())
	}
	switch destination.Kind() {
	case reflect.Struct:
		var fields protoreflect.FieldDescriptors
		if o.RawJSON != nil && destination.CanAddr() {
			if message, ok := destination.Addr().Interface().(proto.Message); ok {
				fields = message.ProtoReflect().Descriptor().Fields()
			}
		}
		var object map[string]json.RawMessage
		if err := json.Unmarshal(data, &object); err != nil {
			return err
		}
		for i := range destination.NumField() {
			field := destination.Type().Field(i)
			if !field.IsExported() {
				continue
			}
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if name == "" {
				name = field.Name
			}
			if value, ok := object[name]; ok {
				if fields != nil {
					descriptor := fields.ByName(protoreflect.Name(name))
					if descriptor != nil && o.RawJSON(descriptor) {
						if destination.Field(i).Type() != reflect.TypeFor[[]byte]() {
							return errors.New("raw JSON field must contain bytes")
						}
						destination.Field(i).SetBytes(bytes.Clone(value))
						delete(object, name)
						continue
					}
				}
				if err := o.decodeJSONValue(value, destination.Field(i)); err != nil {
					return err
				}
				delete(object, name)
			}
		}
		if len(object) != 0 {
			return errors.New("unknown message JSON field")
		}
	case reflect.Slice:
		if destination.Type().Elem().Kind() == reflect.Uint8 {
			return json.Unmarshal(data, destination.Addr().Interface())
		}
		var items []json.RawMessage
		if err := json.Unmarshal(data, &items); err != nil {
			return err
		}
		destination.Set(reflect.MakeSlice(destination.Type(), len(items), len(items)))
		for i, item := range items {
			if err := o.decodeJSONValue(item, destination.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		var items map[string]json.RawMessage
		if err := json.Unmarshal(data, &items); err != nil {
			return err
		}
		destination.Set(reflect.MakeMapWithSize(destination.Type(), len(items)))
		for key, item := range items {
			value := reflect.New(destination.Type().Elem()).Elem()
			if err := o.decodeJSONValue(item, value); err != nil {
				return err
			}
			destination.SetMapIndex(reflect.ValueOf(key), value)
		}
	default:
		return json.Unmarshal(data, destination.Addr().Interface())
	}
	return nil
}

// MarshalJSON represents a column group as an array of column names.
func (g *StringGroup) MarshalJSON() ([]byte, error) { return json.Marshal(g.Values) }

// UnmarshalJSON restores an array of column names.
func (g *StringGroup) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, &g.Values) }

func isEmptyJSONValue(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return value.Len() == 0
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64,
		reflect.Interface, reflect.Pointer:
		return value.IsZero()
	default:
		return false
	}
}

// MarshalMessageJSON preserves exact typed SQL values in stored message JSON.
func MarshalMessageJSON(message proto.Message) ([]byte, error) {
	return (JSONOptions{}).Marshal(message)
}

// UnmarshalMessageJSON decodes the same representation and rejects unknown fields.
func UnmarshalMessageJSON(data []byte, message proto.Message) error {
	return (JSONOptions{}).Unmarshal(data, message)
}
