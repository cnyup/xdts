package mysql

import (
	"bytes"
	"reflect"

	"google.golang.org/protobuf/proto"
)

var protoMessageType = reflect.TypeFor[proto.Message]()

func rowsEqual(left, right Row) bool {
	a, b := reflect.ValueOf(left), reflect.ValueOf(right)
	if a.Type() != b.Type() || a.IsNil() || b.IsNil() {
		return reflect.DeepEqual(left, right)
	}
	a, b = a.Elem(), b.Elem()
	for i := 0; i < a.NumField(); i++ {
		if !rowValueEqual(a.Field(i), b.Field(i)) {
			return false
		}
	}
	return true
}

// rowValueEqual compares one row field. It runs for every retained row of every
// table on each state transaction, so the walk must stay allocation-free on the
// dominant paths: interface unwrapping happens before dispatch and byte slices
// are compared in one pass instead of element by element.
func rowValueEqual(left, right reflect.Value) bool {
	for left.Kind() == reflect.Interface || right.Kind() == reflect.Interface {
		if left.IsNil() || right.IsNil() {
			return left.IsNil() == right.IsNil()
		}
		left, right = left.Elem(), right.Elem()
	}
	// Distinct types are never deep-equal; checking first also keeps the
	// generated-message assertion below total.
	if left.Type() != right.Type() {
		return false
	}
	// Generated messages contain internal caches that do not represent row data.
	if left.Type().Implements(protoMessageType) {
		return proto.Equal(left.Interface().(proto.Message), right.Interface().(proto.Message))
	}
	switch left.Kind() {
	case reflect.Slice:
		if left.IsNil() != right.IsNil() || left.Len() != right.Len() {
			return false
		}
		// Encoded outbound bodies dominate the outbox rows. Comparing them one
		// element at a time boxes every byte through reflect.
		if left.Type().Elem().Kind() == reflect.Uint8 {
			return bytes.Equal(left.Bytes(), right.Bytes())
		}
		for i := 0; i < left.Len(); i++ {
			if !rowValueEqual(left.Index(i), right.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if left.IsNil() != right.IsNil() || left.Len() != right.Len() {
			return false
		}
		for _, key := range left.MapKeys() {
			other := right.MapIndex(key)
			if !other.IsValid() || !rowValueEqual(left.MapIndex(key), other) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(left.Interface(), right.Interface())
	}
}
