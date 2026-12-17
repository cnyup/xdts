package resources

import (
	"errors"
	"reflect"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

func copyFields(destination, source any) error {
	return copyValue(reflect.ValueOf(destination).Elem(), reflect.ValueOf(source))
}
func namedField(value reflect.Value, name string) reflect.Value {
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return reflect.Value{}
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return reflect.Value{}
	}
	for i := range value.NumField() {
		field := value.Type().Field(i)
		if field.IsExported() && strings.EqualFold(field.Name, name) {
			return value.Field(i)
		}
	}
	return reflect.Value{}
}
func copyValue(destination, source reflect.Value) error {
	if source.IsValid() && source.Kind() == reflect.Interface {
		if source.IsNil() {
			source = reflect.Value{}
		} else {
			source = source.Elem()
		}
	}
	if destination.Type() == reflect.TypeFor[*valuev1alpha1.SQLValue]() {
		if source.IsValid() && source.Type() == destination.Type() {
			destination.Set(reflect.ValueOf(source.Interface().(*valuev1alpha1.SQLValue).DeepCopy()))
			return nil
		}
		var native any
		if source.IsValid() {
			native = source.Interface()
		}
		encoded, err := valuev1alpha1.NewSQLValue(native)
		if err != nil {
			return err
		}
		destination.Set(reflect.ValueOf(encoded))
		return nil
	}
	if !source.IsValid() {
		return nil
	}
	if destination.Type() == reflect.TypeFor[time.Time]() && source.Type() == reflect.TypeFor[*timestamppb.Timestamp]() {
		if !source.IsNil() {
			destination.Set(reflect.ValueOf(source.Interface().(*timestamppb.Timestamp).AsTime()))
		}
		return nil
	}
	if destination.Type() == reflect.TypeFor[*timestamppb.Timestamp]() && source.Type() == reflect.TypeFor[time.Time]() {
		instant := source.Interface().(time.Time)
		if !instant.IsZero() {
			destination.Set(reflect.ValueOf(timestamppb.New(instant)))
		}
		return nil
	}
	if source.Type() == reflect.TypeFor[*valuev1alpha1.SQLValue]() && destination.Kind() == reflect.Interface {
		native, err := source.Interface().(*valuev1alpha1.SQLValue).Native()
		if err != nil {
			return err
		}
		if native != nil {
			destination.Set(reflect.ValueOf(native))
		}
		return nil
	}
	if source.Type() == reflect.TypeFor[*valuev1alpha1.StringGroup]() {
		return copyValue(destination, reflect.ValueOf(source.Interface().(*valuev1alpha1.StringGroup).GetValues()))
	}
	if destination.Type() == reflect.TypeFor[*valuev1alpha1.StringGroup]() && source.Kind() == reflect.Slice {
		group := &valuev1alpha1.StringGroup{}
		if err := copyValue(reflect.ValueOf(&group.Values).Elem(), source); err != nil {
			return err
		}
		destination.Set(reflect.ValueOf(group))
		return nil
	}
	if destination.Kind() == reflect.Pointer {
		if source.Kind() == reflect.Pointer && source.IsNil() {
			return nil
		}
		if destination.IsNil() {
			destination.Set(reflect.New(destination.Type().Elem()))
		}
		if source.Kind() == reflect.Pointer {
			source = source.Elem()
		}
		return copyValue(destination.Elem(), source)
	}
	if source.Kind() == reflect.Pointer {
		if source.IsNil() {
			return nil
		}
		source = source.Elem()
	}
	switch destination.Kind() {
	case reflect.Struct:
		if source.Kind() != reflect.Struct {
			return errors.New("unsupported resource field type")
		}
		if destination.Type() == reflect.TypeFor[time.Time]() {
			destination.Set(source)
			return nil
		}
		for i := range destination.NumField() {
			field := destination.Type().Field(i)
			if !field.IsExported() {
				continue
			}
			if value := namedField(source, field.Name); value.IsValid() {
				if err := copyValue(destination.Field(i), value); err != nil {
					return err
				}
			}
		}
	case reflect.Slice:
		if source.Kind() != reflect.Slice {
			return errors.New("unsupported resource field type")
		}
		destination.Set(reflect.MakeSlice(destination.Type(), source.Len(), source.Len()))
		for i := range source.Len() {
			if err := copyValue(destination.Index(i), source.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		if source.Kind() != reflect.Map {
			return errors.New("unsupported resource field type")
		}
		destination.Set(reflect.MakeMapWithSize(destination.Type(), source.Len()))
		for it := source.MapRange(); it.Next(); {
			value := reflect.New(destination.Type().Elem()).Elem()
			if err := copyValue(value, it.Value()); err != nil {
				return err
			}
			destination.SetMapIndex(it.Key(), value)
		}
	default:
		if source.Type().AssignableTo(destination.Type()) {
			destination.Set(source)
			return nil
		}
		if source.CanInt() && destination.CanInt() && !destination.OverflowInt(source.Int()) {
			destination.SetInt(source.Int())
			return nil
		}
		return errors.New("unsupported resource field type")
	}
	return nil
}
