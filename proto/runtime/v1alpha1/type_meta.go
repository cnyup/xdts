package v1alpha1

import (
	"errors"

	"google.golang.org/protobuf/encoding/protowire"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	apiVersionField   protowire.Number = 100
	resourceKindField protowire.Number = 101
)

func envelopeKindMeta(kind string) (*metav1.KindMeta, error) {
	var resourceKind string
	apiVersion := APIVersion
	switch kind {
	case KindHello:
		resourceKind = "Hello"
	case KindConfig:
		resourceKind = "RuntimeConfig"
	case KindConfigAck:
		resourceKind = "ConfigurationAcknowledgement"
	case KindCommand:
		resourceKind = "Command"
	case KindCommandAck:
		resourceKind = "CommandAcknowledgement"
	case KindHeartbeat:
		resourceKind = "Heartbeat"
	case KindStatus:
		resourceKind = "NodeStatus"
		apiVersion = telemetryv1alpha1.APIVersion
	case KindMetrics:
		resourceKind = "Metric"
		apiVersion = telemetryv1alpha1.APIVersion
	case KindLog:
		resourceKind = "LogRecord"
		apiVersion = telemetryv1alpha1.APIVersion
	case KindData:
		resourceKind = "DataBatch"
		apiVersion = datav1alpha1.APIVersion
	case KindDataAck:
		resourceKind = "DataAcknowledgement"
	case KindControl:
		resourceKind = "PipelineControl"
	default:
		return nil, errors.New("unsupported message kind")
	}
	return &metav1.KindMeta{ApiVersion: apiVersion, Kind: resourceKind}, nil
}

func validateEnvelopeKindMeta(kind string, typeMeta *metav1.KindMeta) error {
	expected, err := envelopeKindMeta(kind)
	if err != nil {
		return err
	}
	if typeMeta.ApiVersion != expected.ApiVersion {
		return errors.New("unsupported message api version")
	}
	if typeMeta.Kind != expected.Kind {
		return errors.New("message kind and type metadata do not match")
	}
	return nil
}

// validateEnvelopeMetadataFields rejects missing, repeated or mistyped metadata
// before the Protobuf decoder's singular-field replacement rules can hide it.
func validateEnvelopeMetadataFields(body []byte) error {
	var haveAPIVersion, haveResourceKind bool
	for len(body) > 0 {
		number, wireType, size := protowire.ConsumeField(body)
		if size < 0 {
			return errors.New("invalid message field encoding")
		}
		body = body[size:]
		if number == apiVersionField || number == resourceKindField {
			if wireType != protowire.BytesType {
				return errors.New("invalid message type metadata encoding")
			}
			if number == apiVersionField {
				if haveAPIVersion {
					return errors.New("duplicate message api version")
				}
				haveAPIVersion = true
			} else {
				if haveResourceKind {
					return errors.New("duplicate message resource kind")
				}
				haveResourceKind = true
			}
		}
	}
	if !haveAPIVersion || !haveResourceKind {
		return errors.New("message type metadata is required")
	}
	return nil
}
