package iproto

import (
	"google.golang.org/protobuf/proto"
)

// MessageOrEmpty borrows an existing message, or supplies a read-only zero value.
func MessageOrEmpty[T proto.Message](message T) T {
	if !message.ProtoReflect().IsValid() {
		return message.ProtoReflect().New().Interface().(T)
	}
	return message
}

// CloneMessage preserves the value semantics of an owned generated message.
// A missing entry in a message collection becomes an independent empty message.
func CloneMessage[T proto.Message](message T) T {
	if !message.ProtoReflect().IsValid() {
		return message.ProtoReflect().New().Interface().(T)
	}
	return proto.Clone(message).(T)
}
