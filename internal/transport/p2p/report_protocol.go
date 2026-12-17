package p2p

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"uuid"

	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	maxReportRecords = 64
	reportBatchBytes = 1 << 20
	maxReportBatch   = runtimev1alpha1.MaxWireSize + maxRPCMetadata + 4
)

// ReportRecord is one immutable envelope at its durable Node sequence.
type ReportRecord struct {
	Sequence uint64
	Body     []byte
}

// ReportBatch preserves a Node's durable report stream across RPC reconnects.
type ReportBatch struct {
	NodeID  string
	Stream  string
	Records []ReportRecord
}

// bodyBytes is the number of report bytes the batch carries.
func (b ReportBatch) bodyBytes() int {
	size := 0
	for _, record := range b.Records {
		size += len(record.Body)
	}
	return size
}

// ReportAck confirms a prefix committed to the Manager's authoritative storage.
type ReportAck struct {
	Stream   string `json:"stream"`
	Sequence uint64 `json:"sequence"`
}

// ReportHandler returns only after report effects and their receipt commit.
type ReportHandler func(context.Context, ReportBatch) error

type reportDescriptor struct {
	Sequence uint64 `json:"sequence"`
	Size     int    `json:"size"`
}

type reportHeader struct {
	NodeID  string             `json:"node_id"`
	Stream  string             `json:"stream"`
	Records []reportDescriptor `json:"records"`
}

func (h reportHeader) validate() error {
	if !metav1.ValidID(h.NodeID) || !validReportStream(h.Stream) || len(h.Records) == 0 || len(h.Records) > maxReportRecords {
		return errInvalid
	}
	var previous uint64
	size := 0
	for _, record := range h.Records {
		if record.Sequence <= previous || record.Sequence > math.MaxInt64 || record.Size < 1 || record.Size > runtimev1alpha1.MaxWireSize {
			return errInvalid
		}
		previous = record.Sequence
		size += record.Size
	}
	if len(h.Records) > 1 && size > reportBatchBytes {
		return errInvalid
	}
	return nil
}

// Marshal uses a bounded JSON header followed by raw Protobuf envelopes. Large
// metadata reports remain valid singletons without base64 size amplification.
func (b ReportBatch) Marshal() ([]byte, error) {
	header := reportHeader{NodeID: b.NodeID, Stream: b.Stream}
	size := 4
	for _, record := range b.Records {
		header.Records = append(header.Records, reportDescriptor{Sequence: record.Sequence, Size: len(record.Body)})
		size += len(record.Body)
	}
	if err := header.validate(); err != nil {
		return nil, err
	}
	metadata, err := json.Marshal(header)
	if err != nil || len(metadata) > maxRPCMetadata {
		return nil, errInvalid
	}
	packet := make([]byte, size+len(metadata))
	binary.BigEndian.PutUint32(packet[:4], uint32(len(metadata)))
	offset := 4 + copy(packet[4:], metadata)
	for _, record := range b.Records {
		offset += copy(packet[offset:], record.Body)
	}
	return packet, nil
}

// DecodeReportBatch validates all lengths before borrowing immutable envelopes
// from packet. Its caller owns packet until processing completes.
func DecodeReportBatch(packet []byte) (ReportBatch, error) {
	var batch ReportBatch
	if len(packet) < 4 || len(packet) > maxReportBatch {
		return batch, errInvalid
	}
	size := int(binary.BigEndian.Uint32(packet[:4]))
	if size < 1 || size > maxRPCMetadata || size > len(packet)-4 {
		return batch, errInvalid
	}
	var header reportHeader
	decoder := json.NewDecoder(bytes.NewReader(packet[4 : 4+size]))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&header) != nil || decoder.Decode(new(any)) != io.EOF || header.validate() != nil {
		return batch, errInvalid
	}
	batch.NodeID, batch.Stream = header.NodeID, header.Stream
	offset := 4 + size
	for _, record := range header.Records {
		if record.Size > len(packet)-offset {
			return ReportBatch{}, errInvalid
		}
		batch.Records = append(batch.Records, ReportRecord{Sequence: record.Sequence, Body: packet[offset : offset+record.Size]})
		offset += record.Size
	}
	if offset != len(packet) {
		return ReportBatch{}, errInvalid
	}
	return batch, nil
}

func validReportStream(stream string) bool {
	id, err := uuid.Parse(stream)
	return err == nil && id != uuid.Nil() && id.String() == stream
}
