// Package publication encodes signed jobs and sends them without owning node state.
package publication

import (
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/transport"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Encoder creates messages for one immutable node identity.
type Encoder struct{ nodeID string }

// Envelope encodes a typed payload with the current message API metadata.
func (e *Encoder) Envelope(kind, pipeline string, revision uint64, payload proto.Message) (*runtimev1alpha1.Envelope, error) {
	if err := transport.ValidateMessageSize(proto.Size(payload)); err != nil {
		return nil, err
	}
	envelope, err := runtimev1alpha1.NewEnvelope(kind, e.nodeID, pipeline, revision, payload)
	if err != nil {
		return nil, err
	}
	if err := transport.ValidateMessageSize(envelope.SignedSize()); err != nil {
		return nil, err
	}
	return envelope, nil
}

// Job signs an existing envelope and returns its independently encoded publication.
func (e *Encoder) Job(envelope *runtimev1alpha1.Envelope, route, token, batchID string) (journal.Publication, error) {
	if err := transport.ValidateMessageSize(envelope.SignedSize()); err != nil {
		return journal.Publication{}, err
	}
	body, err := envelope.Encode(token)
	if err != nil {
		return journal.Publication{}, err
	}
	return journal.Publication{ID: envelope.Id, Route: route, Body: body, BatchID: batchID}, nil
}

// Build creates and signs one publication without persisting or sending it.
func (e *Encoder) Build(kind, pipeline string, revision uint64, payload proto.Message, route, token, batchID string) (journal.Publication, error) {
	envelope, err := e.Envelope(kind, pipeline, revision, payload)
	if err != nil {
		return journal.Publication{}, err
	}
	return e.Job(envelope, route, token, batchID)
}

// NewEncoder binds message construction to the supplied node identity.
func NewEncoder(nodeID string) *Encoder { return &Encoder{nodeID: nodeID} }
