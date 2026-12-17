package v1alpha1

import (
	"errors"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// DecodePayload copies the envelope payload into an independently owned generated message.
func (x *Envelope) DecodePayload(destination proto.Message) error {
	message, err := x.payloadMessage()
	if err != nil {
		return err
	}
	if err := validateProtoMessage(message.ProtoReflect(), 0); err != nil {
		return err
	}
	if cfg, ok := message.(*RuntimeConfig); ok {
		if err := cfg.ValidateScripts(); err != nil {
			return err
		}
	}
	if destination == nil || !destination.ProtoReflect().IsValid() || destination.ProtoReflect().Descriptor().FullName() != message.ProtoReflect().Descriptor().FullName() {
		return errors.New("payload type does not match destination")
	}
	proto.Reset(destination)
	proto.Merge(destination, message)
	return nil
}

func (x *Envelope) setPayload(message proto.Message) error {
	switch x.Kind {
	case KindControl:
		x.Payload = &Envelope_Control{Control: message.(*PipelineControl)}
	case KindHello:
		x.Payload = &Envelope_Hello{Hello: message.(*Hello)}
	case KindHeartbeat:
		x.Payload = &Envelope_Heartbeat{Heartbeat: message.(*Hello)}
	case KindConfig:
		x.Payload = &Envelope_Config{Config: message.(*RuntimeConfig)}
	case KindConfigAck:
		x.Payload = &Envelope_ConfigAck{ConfigAck: message.(*Ack)}
	case KindCommand:
		x.Payload = &Envelope_Command{Command: message.(*Command)}
	case KindCommandAck:
		x.Payload = &Envelope_CommandAck{CommandAck: message.(*Ack)}
	case KindStatus:
		x.Payload = &Envelope_Status{Status: message.(*telemetryv1alpha1.NodeStatus)}
	case KindMetrics:
		x.Payload = &Envelope_Metrics{Metrics: message.(*telemetryv1alpha1.Metric)}
	case KindLog:
		x.Payload = &Envelope_Log{Log: message.(*telemetryv1alpha1.LogRecord)}
	case KindData:
		x.Payload = &Envelope_Data{Data: message.(*datav1alpha1.DataBatch)}
	case KindDataAck:
		x.Payload = &Envelope_DataAck{DataAck: message.(*Ack)}
	default:
		return errors.New("unsupported message kind")
	}
	return nil
}

func (x *Envelope) payloadMessage() (proto.Message, error) {
	if x == nil {
		return nil, errors.New("missing message")
	}
	var message proto.Message
	var expected string
	switch payload := x.Payload.(type) {
	case *Envelope_Control:
		expected, message = KindControl, payload.Control
	case *Envelope_Hello:
		expected, message = KindHello, payload.Hello
	case *Envelope_Heartbeat:
		expected, message = KindHeartbeat, payload.Heartbeat
	case *Envelope_Config:
		expected, message = KindConfig, payload.Config
	case *Envelope_ConfigAck:
		expected, message = KindConfigAck, payload.ConfigAck
	case *Envelope_Command:
		expected, message = KindCommand, payload.Command
	case *Envelope_CommandAck:
		expected, message = KindCommandAck, payload.CommandAck
	case *Envelope_Status:
		expected, message = KindStatus, payload.Status
	case *Envelope_Metrics:
		expected, message = KindMetrics, payload.Metrics
	case *Envelope_Log:
		expected, message = KindLog, payload.Log
	case *Envelope_Data:
		expected, message = KindData, payload.Data
	case *Envelope_DataAck:
		expected, message = KindDataAck, payload.DataAck
	default:
		return nil, errors.New("missing typed message payload")
	}
	if expected != x.Kind || message == nil || !message.ProtoReflect().IsValid() {
		return nil, errors.New("message kind and payload do not match")
	}
	return message, nil
}

func validateProtoMessage(message protoreflect.Message, depth int) error {
	if !message.IsValid() {
		return errors.New("message contains a nil entry")
	}
	if depth > 128 {
		return errors.New("message nesting exceeds limit")
	}
	unknown := message.GetUnknown()
	for len(unknown) > 0 {
		number, _, size := protowire.ConsumeField(unknown)
		if size < 0 {
			return errors.New("invalid message field encoding")
		}
		if message.Descriptor().ReservedRanges().Has(protoreflect.FieldNumber(number)) {
			return errors.New("message contains a retired field")
		}
		unknown = unknown[size:]
	}
	if message.Descriptor().FullName() == "google.protobuf.Timestamp" {
		if err := message.Interface().(*timestamppb.Timestamp).CheckValid(); err != nil {
			return errors.New("invalid message timestamp")
		}
	}
	if value, ok := message.Interface().(*valuev1alpha1.SQLValue); ok {
		if _, err := value.Native(); err != nil {
			return err
		}
	}
	if control, ok := message.Interface().(*PipelineControl); ok && control.GetCommitted().GetCommitted() != nil {
		return errors.New("nested control acknowledgements")
	}
	var validationErr error
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() != protoreflect.MessageKind {
			return true
		}
		check := func(value protoreflect.Value) bool {
			validationErr = validateProtoMessage(value.Message(), depth+1)
			return validationErr == nil
		}
		if field.IsMap() {
			if field.MapValue().Kind() == protoreflect.MessageKind {
				value.Map().Range(func(_ protoreflect.MapKey, value protoreflect.Value) bool { return check(value) })
			}
		} else if field.IsList() {
			for i := 0; i < value.List().Len(); i++ {
				if !check(value.List().Get(i)) {
					break
				}
			}
		} else {
			check(value)
		}
		return validationErr == nil
	})
	return validationErr
}

func payloadMessage(kind string) (proto.Message, error) {
	switch kind {
	case KindControl:
		return &PipelineControl{}, nil
	case KindHello, KindHeartbeat:
		return &Hello{}, nil
	case KindConfig:
		return &RuntimeConfig{}, nil
	case KindConfigAck, KindCommandAck, KindDataAck:
		return &Ack{}, nil
	case KindCommand:
		return &Command{}, nil
	case KindStatus:
		return &telemetryv1alpha1.NodeStatus{}, nil
	case KindMetrics:
		return &telemetryv1alpha1.Metric{}, nil
	case KindLog:
		return &telemetryv1alpha1.LogRecord{}, nil
	case KindData:
		return &datav1alpha1.DataBatch{}, nil
	default:
		return nil, errors.New("unsupported message kind")
	}
}
