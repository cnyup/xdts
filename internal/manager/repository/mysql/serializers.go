package mysql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"uuid"

	"gorm.io/gorm/schema"
)

type uuidSerializer struct{}

// Value encodes a nonzero row UUID as an independent 16-byte SQL value.
func (uuidSerializer) Value(_ context.Context, _ *schema.Field, _ reflect.Value, value any) (any, error) {
	id, ok := value.(uuid.UUID)
	if !ok || id == uuid.Nil() {
		return nil, errors.New("invalid manager row UUID")
	}
	return append([]byte{}, id[:]...), nil
}

// Scan validates the binary SQL UUID and assigns the destination row field.
func (uuidSerializer) Scan(ctx context.Context, field *schema.Field, dst reflect.Value, value any) error {
	var data []byte
	switch value := value.(type) {
	case []byte:
		data = value
	case sql.RawBytes:
		data = value
	case string:
		data = []byte(value)
	default:
		return errors.New("invalid manager row UUID encoding")
	}
	if len(data) != 16 || field.FieldType != reflect.TypeFor[uuid.UUID]() {
		return errors.New("invalid manager row UUID encoding")
	}
	var id uuid.UUID
	copy(id[:], data)
	if id == uuid.Nil() {
		return errors.New("invalid manager row UUID")
	}
	field.ReflectValueOf(ctx, dst).Set(reflect.ValueOf(id))
	return nil
}

// jsonSerializer preserves numbers in interface-valued JSON columns.
type jsonSerializer struct{}

// Value encodes a domain value for a manager JSON column.
func (jsonSerializer) Value(_ context.Context, _ *schema.Field, _ reflect.Value, value any) (any, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, errors.New("encode manager JSON column failed")
	}
	return string(data), nil
}

// Scan decodes one complete JSON value and assigns the destination row field.
func (jsonSerializer) Scan(ctx context.Context, field *schema.Field, dst reflect.Value, value any) error {
	var data []byte
	switch value := value.(type) {
	case nil:
		field.ReflectValueOf(ctx, dst).Set(reflect.Zero(field.FieldType))
		return nil
	case []byte:
		data = value
	case sql.RawBytes:
		data = value
	case string:
		data = []byte(value)
	default:
		return errors.New("invalid manager JSON column encoding")
	}
	parsed := reflect.New(field.FieldType)
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(parsed.Interface()); err != nil {
		return errors.New("decode manager JSON column failed")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("invalid manager JSON column trailing data")
	}
	field.ReflectValueOf(ctx, dst).Set(parsed.Elem())
	return nil
}
