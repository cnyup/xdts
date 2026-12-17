package v1alpha1

import (
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// ProtocolVersion identifies the current Protobuf contract.
const ProtocolVersion = 1
const (
	// KindHello identifies a node registration announcement.
	KindHello = "hello"
	// KindConfig identifies a node's runtime configuration.
	KindConfig = "config"
	// KindConfigAck identifies an acknowledgement of an applied configuration.
	KindConfigAck = "config-ack"
	// KindCommand identifies an operation sent to a node.
	KindCommand = "command"
	// KindCommandAck identifies a node operation's result.
	KindCommandAck = "command-ack"
	// KindHeartbeat identifies a node liveness announcement.
	KindHeartbeat = "heartbeat"
	// KindStatus identifies a pipeline processing status.
	KindStatus = "status"
	// KindMetrics identifies pipeline processing measurements.
	KindMetrics = "metrics"
	// KindLog identifies a node or pipeline log record.
	KindLog = "log"
	// KindData identifies a batch sent through one Pipeline data queue.
	KindData = "data"
	// KindDataAck identifies an acknowledgement of a data batch.
	KindDataAck = "data-ack"
	// KindControl identifies a durable pipeline ownership or checkpoint message.
	KindControl = "control"
)

func (x *Envelope) signingPayload() ([]byte, error) {
	if x == nil {
		return nil, errors.New("missing message")
	}
	if err := validateEnvelopeKindMeta(x.Kind, &metav1.KindMeta{ApiVersion: x.ApiVersion, Kind: x.ResourceKind}); err != nil {
		return nil, err
	}
	if x.At == nil || x.At.CheckValid() != nil {
		return nil, errors.New("invalid message timestamp")
	}
	if _, err := x.payloadMessage(); err != nil {
		return nil, err
	}
	wire := x.unsigned()
	if proto.Size(wire)+protowire.SizeTag(8)+protowire.SizeBytes(sha256.Size) > MaxWireSize {
		return nil, errors.New("message exceeds size limit")
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(wire)
}

// unsigned borrows immutable payload and unknown fields for sizing and signing.
// The returned envelope must not be modified below either borrowed field.
func (x *Envelope) unsigned() *Envelope {
	wire := &Envelope{
		Version: x.Version, Id: x.Id, Kind: x.Kind, NodeId: x.NodeId, PipelineId: x.PipelineId,
		Revision: x.Revision, At: x.At, Payload: x.Payload, ApiVersion: x.ApiVersion, ResourceKind: x.ResourceKind,
	}
	wire.ProtoReflect().SetUnknown(x.ProtoReflect().GetUnknown())
	return wire
}

// SignedSize returns the encoded size with a SHA-256 signature without copying
// the payload. It includes envelope metadata and unknown fields.
func (x *Envelope) SignedSize() int {
	if x == nil {
		return 0
	}
	return proto.Size(x.unsigned()) + protowire.SizeTag(8) + protowire.SizeBytes(sha256.Size)
}

// Sign authenticates the complete envelope, including unknown fields.
func (x *Envelope) Sign(token string) error {
	if len(token) < 16 {
		return errors.New("message token must have at least 16 characters")
	}
	body, err := x.signingPayload()
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, []byte(token))
	_, _ = mac.Write(body)
	x.Signature = mac.Sum(nil)
	return nil
}

// Verify authenticates the message identity, schema and signature.
func (x *Envelope) Verify(token string) bool {
	if x == nil || x.Version != ProtocolVersion || len(token) < 16 || !metav1.ValidID(x.Id) || !metav1.ValidID(x.NodeId) {
		return false
	}
	body, err := x.signingPayload()
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(token))
	_, _ = mac.Write(body)
	return hmac.Equal(x.Signature, mac.Sum(nil))
}

// Encode signs an independent envelope and encodes it for transport.
func (x *Envelope) Encode(token string) ([]byte, error) {
	if x == nil {
		return nil, errors.New("missing message")
	}
	if x.SignedSize() > MaxWireSize {
		return nil, errors.New("message exceeds size limit")
	}
	wire := proto.Clone(x).(*Envelope)
	if err := wire.Sign(token); err != nil {
		return nil, err
	}
	return wire.Marshal()
}

// Marshal preserves a received signature and unknown fields.
func (x *Envelope) Marshal() ([]byte, error) {
	if x == nil {
		return nil, errors.New("missing message")
	}
	if proto.Size(x) > MaxWireSize {
		return nil, errors.New("message exceeds size limit")
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(x)
	if err != nil {
		return nil, err
	}
	if len(body) > MaxWireSize {
		return nil, errors.New("message exceeds size limit")
	}
	return body, nil
}

// PayloadBytes returns a deterministic payload encoding for deduplication.
func (x *Envelope) PayloadBytes() []byte {
	message, err := x.payloadMessage()
	if err != nil {
		return nil
	}
	body, _ := proto.MarshalOptions{Deterministic: true}.Marshal(message)
	return body
}

// NewEnvelope assigns routing identity to a strongly typed message payload.
func NewEnvelope(kind, nodeID, pipelineID string, revision uint64, payload proto.Message) (*Envelope, error) {
	meta, err := envelopeKindMeta(kind)
	if err != nil {
		return nil, err
	}
	wire := &Envelope{
		Version:      ProtocolVersion,
		Id:           metav1.NewID(),
		Kind:         kind,
		NodeId:       nodeID,
		PipelineId:   pipelineID,
		Revision:     revision,
		At:           timestamppb.Now(),
		ApiVersion:   meta.ApiVersion,
		ResourceKind: meta.Kind,
	}
	message := payload
	if message == nil || !message.ProtoReflect().IsValid() {
		return nil, errors.New("payload must be a generated protobuf message")
	}
	if proto.Size(message) > MaxWireSize {
		return nil, errors.New("message payload exceeds size limit")
	}
	expected, err := payloadMessage(kind)
	if err != nil {
		return nil, err
	}
	if expected.ProtoReflect().Descriptor().FullName() != message.ProtoReflect().Descriptor().FullName() {
		return nil, errors.New("message kind and payload do not match")
	}
	if err := validateProtoMessage(message.ProtoReflect(), 0); err != nil {
		return nil, err
	}
	if cfg, ok := message.(*RuntimeConfig); ok {
		if err := cfg.ValidateScripts(); err != nil {
			return nil, err
		}
	}
	if err := wire.setPayload(proto.Clone(message)); err != nil {
		return nil, err
	}
	return wire, nil
}

// DecodeEnvelope checks envelope structure. Verify authenticates the signature separately.
func DecodeEnvelope(body []byte) (*Envelope, error) {
	if len(body) > MaxWireSize {
		return nil, errors.New("message exceeds size limit")
	}
	wire := &Envelope{}
	if err := (proto.UnmarshalOptions{RecursionLimit: 128}).Unmarshal(body, wire); err != nil {
		return nil, errors.New("invalid message encoding")
	}
	if wire.Version != ProtocolVersion {
		return nil, fmt.Errorf("unsupported protocol version %d", wire.Version)
	}
	if err := validateEnvelopeMetadataFields(body); err != nil {
		return nil, err
	}
	if err := validateEnvelopeKindMeta(wire.Kind, &metav1.KindMeta{ApiVersion: wire.ApiVersion, Kind: wire.ResourceKind}); err != nil {
		return nil, err
	}
	if !metav1.ValidID(wire.Id) || !metav1.ValidID(wire.NodeId) || wire.At == nil || len(wire.Signature) != sha256.Size {
		return nil, errors.New("invalid message identity")
	}
	if err := validateProtoMessage(wire.ProtoReflect(), 0); err != nil {
		return nil, err
	}
	if _, err := wire.payloadMessage(); err != nil {
		return nil, err
	}
	return wire, nil
}
