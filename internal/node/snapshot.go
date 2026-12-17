package node

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/node/journal"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	nodeSnapshotVersion = 1
	maxNodeSnapshotSize = 256 << 20
)

// nodeSnapshot is used only at the node's synchronous store boundary. Runtime
// state and rollback copies retain their independently owned, typed batches.
type nodeSnapshot struct {
	state RuntimeState
	// docs, when set, replaces the inline Pending, Windows and large Outbox
	// jobs with references to their own documents (see batch_docs.go). inline
	// is then the part of the outbox that stays in this document.
	docs   *batchDocRefs
	inline map[string]journal.Publication
}

type nodeSnapshotJSON struct {
	Version int                         `json:"node_snapshot_version"`
	Layout  int                         `json:"state_layout,omitempty"`
	State   RuntimeState                `json:"state"`
	Pending map[string]snapshotBatch    `json:"pending_batches"`
	Windows map[string][]snapshotWindow `json:"window_batches"`
	// Batches is present only in the batch-document layout.
	Batches *batchDocRefs `json:"batch_docs,omitempty"`
	// Keep changing report jobs after immutable pending bodies for chunk reuse.
	Outbox map[string]journal.Publication `json:"outbox"`
}

type snapshotWindow struct {
	Batch    snapshotBatch `json:"batch"`
	Prepared []byte        `json:"prepared,omitempty"`
	Loading  bool          `json:"loading"`
}

type snapshotBatch []byte

// UnmarshalJSON decodes one size-limited snapshot batch.
func (b *snapshotBatch) UnmarshalJSON(body []byte) error {
	decoded, err := decodeSnapshotBatch(body, runtimev1alpha1.MaxWireSize)
	if err != nil {
		return err
	}
	*b = decoded
	return nil
}

// MarshalJSON encodes a node snapshot without mutating live runtime state.
func (s nodeSnapshot) MarshalJSON() ([]byte, error) {
	wire := nodeSnapshotJSON{Version: nodeSnapshotVersion, State: s.state, Outbox: s.state.Outbox}
	encodedBatchBytes := 0
	// Only the DTO is changed; the synchronous owner retains all live references.
	wire.State.Pending, wire.State.Windows, wire.State.Outbox = nil, nil, nil
	if s.docs != nil {
		wire.State.Stages, wire.State.History = nil, nil
		wire.Layout, wire.Batches, wire.Outbox = batchDocLayout, s.docs, s.inline
		body, err := json.Marshal(wire)
		if err != nil {
			return nil, errors.New("encode node snapshot failed")
		}
		return body, nil
	}
	if s.state.Pending != nil {
		wire.Pending = make(map[string]snapshotBatch, len(s.state.Pending))
		for key, batch := range s.state.Pending {
			body, err := encodeSnapshotBatch(batch)
			if err != nil {
				return nil, err
			}
			encodedBatchBytes += base64.StdEncoding.EncodedLen(len(body)) + 2
			if encodedBatchBytes > maxNodeSnapshotSize {
				return nil, errors.New("node snapshot exceeds 256 MiB limit")
			}
			wire.Pending[key] = body
		}
	}
	if s.state.Windows != nil {
		wire.Windows = make(map[string][]snapshotWindow, len(s.state.Windows))
		for key, entries := range s.state.Windows {
			if entries == nil {
				wire.Windows[key] = nil
				continue
			}
			windows := make([]snapshotWindow, len(entries))
			for i, entry := range entries {
				body, err := encodeSnapshotBatch(entry.Batch)
				if err != nil {
					return nil, err
				}
				encodedBatchBytes += base64.StdEncoding.EncodedLen(len(body)) + base64.StdEncoding.EncodedLen(len(entry.Prepared)) + 4
				if encodedBatchBytes > maxNodeSnapshotSize {
					return nil, errors.New("node snapshot exceeds 256 MiB limit")
				}
				windows[i] = snapshotWindow{Batch: body, Prepared: entry.Prepared, Loading: entry.Loading}
			}
			wire.Windows[key] = windows
		}
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return nil, errors.New("encode node snapshot failed")
	}
	if len(body) > maxNodeSnapshotSize {
		return nil, errors.New("node snapshot exceeds 256 MiB limit")
	}
	return body, nil
}

// UnmarshalJSON validates the snapshot and restores its state only after successful decoding.
func (s *nodeSnapshot) UnmarshalJSON(body []byte) error {
	if len(body) > maxNodeSnapshotSize {
		return errors.New("node snapshot exceeds 256 MiB limit")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return errors.New("invalid node snapshot")
	}
	var restored RuntimeState
	if version, exists := fields["node_snapshot_version"]; exists {
		if !bytes.Equal(bytes.TrimSpace(version), []byte("1")) {
			return errors.New("unsupported node snapshot version")
		}
		for _, key := range []string{"pending_batches", "window_batches", "outbox"} {
			if _, exists := fields[key]; !exists {
				return errors.New("incomplete node snapshot")
			}
		}
		if state := bytes.TrimSpace(fields["state"]); len(state) == 0 || state[0] != '{' {
			return errors.New("missing node snapshot state")
		}
		var wire nodeSnapshotJSON
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&wire); err != nil {
			return errors.New("decode node snapshot failed")
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return errors.New("invalid node snapshot trailing data")
		}
		if wire.State.Pending != nil || wire.State.Windows != nil || wire.State.Outbox != nil {
			return errors.New("mixed node snapshot layouts")
		}
		switch wire.Layout {
		case 0:
		case batchDocLayout:
			if len(wire.State.Stages) != 0 || len(wire.State.History) != 0 {
				return errors.New("mixed node snapshot layouts")
			}
		default:
			return errors.New("unsupported node snapshot layout")
		}
		if (wire.Layout == batchDocLayout) != (wire.Batches != nil) || wire.Batches != nil && (wire.Pending != nil || wire.Windows != nil) {
			return errors.New("mixed node snapshot layouts")
		}
		restored = wire.State
		restored.Outbox = wire.Outbox
		s.docs = wire.Batches
		if wire.Pending != nil {
			restored.Pending = make(map[string]*datav1alpha1.DataBatch, len(wire.Pending))
			for key, body := range wire.Pending {
				batch, err := body.restore()
				if err != nil {
					return err
				}
				restored.Pending[key] = batch
			}
		}
		if wire.Windows != nil {
			restored.Windows = make(map[string][]PendingWindowBatch, len(wire.Windows))
			for key, entries := range wire.Windows {
				if entries == nil {
					restored.Windows[key] = nil
					continue
				}
				windows := make([]PendingWindowBatch, len(entries))
				for i, entry := range entries {
					batch, err := entry.Batch.restore()
					if err != nil {
						return err
					}
					windows[i] = PendingWindowBatch{Batch: batch, Prepared: entry.Prepared, Loading: entry.Loading}
				}
				restored.Windows[key] = windows
			}
		}
	} else {
		return errors.New("node snapshot version is required")
	}
	// Decoding and validation must not expose a partially restored owner state.
	s.state = restored
	return nil
}

func (body snapshotBatch) restore() (*datav1alpha1.DataBatch, error) {
	if body == nil {
		return nil, nil
	}
	batch := new(datav1alpha1.DataBatch)
	if err := (proto.UnmarshalOptions{RecursionLimit: 128}).Unmarshal(body, batch); err != nil {
		return nil, errors.New("decode node snapshot batch failed")
	}
	// Binary syntax alone does not validate exact SQL values or timestamps.
	// Reuse the wire boundary's validation and independent ownership semantics.
	envelope := &runtimev1alpha1.Envelope{Kind: runtimev1alpha1.KindData,
		Payload: &runtimev1alpha1.Envelope_Data{Data: batch}}
	validated := new(datav1alpha1.DataBatch)
	if err := envelope.DecodePayload(validated); err != nil {
		return nil, errors.New("invalid node snapshot batch value")
	}
	return validated, nil
}

func decodeSnapshotBatch(body []byte, limit int) (snapshotBatch, error) {
	body = bytes.TrimSpace(body)
	if len(body) > base64.StdEncoding.EncodedLen(limit)+2 {
		return nil, errors.New("node snapshot batch exceeds limit")
	}
	if bytes.Equal(body, []byte("null")) {
		return nil, nil
	}
	if len(body) < 2 || body[0] != '"' {
		return nil, errors.New("invalid node snapshot batch encoding")
	}
	var decoded []byte
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, errors.New("invalid node snapshot batch encoding")
	}
	if len(decoded) > limit {
		return nil, errors.New("node snapshot batch exceeds limit")
	}
	return snapshotBatch(decoded), nil
}

func encodeSnapshotBatch(batch *datav1alpha1.DataBatch) (snapshotBatch, error) {
	if batch == nil {
		return nil, nil
	}
	options := proto.MarshalOptions{Deterministic: true}
	if options.Size(batch) > runtimev1alpha1.MaxWireSize {
		return nil, errors.New("node snapshot batch exceeds limit")
	}
	// Pending batches are already validated by the owner. Stable map ordering
	// preserves the store's chunk comparison when only heartbeat metadata changes.
	// Size and Marshal run consecutively in the same owner, with no intervening
	// mutation or lazy decoding. Reuse only this call's freshly computed sizes.
	options.UseCachedSize = true
	body, err := options.Marshal(batch)
	if err != nil {
		return nil, errors.New("encode node snapshot batch failed")
	}
	if body == nil {
		body = []byte{}
	}
	return snapshotBatch(body), nil
}
