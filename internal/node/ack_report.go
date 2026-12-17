package node

import (
	"bytes"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	maxAckReports     = 64
	maxAckReportBytes = 2 << 20
)

// Only the owner accesses this bounded retry cache. Cached publication bodies
// never change, including when a local confirm has removed their outbox entry.
type ackReport struct {
	kind, nodeID, pipelineID string
	version                  uint32
	revision                 uint64
	payload                  []byte
	job                      journal.Publication
}

func (n *runtimeOwner) persistReport(envelope *runtimev1alpha1.Envelope) error {
	if n.pipelineID != "" && envelope.Kind == runtimev1alpha1.KindConfigAck {
		return nil
	}
	route := iproto.ManagerRoute(envelope.Kind, n.config.GetId())
	ack := envelope.Kind == runtimev1alpha1.KindConfigAck || envelope.Kind == runtimev1alpha1.KindCommandAck
	if ack {
		for _, job := range n.state.Outbox {
			if job.Route != route || job.BatchID != "" {
				continue // Never decode retained data bodies looking for an ACK.
			}
			previous, err := runtimev1alpha1.DecodeEnvelope(job.Body)
			if err == nil && sameAckReport(previous, envelope) {
				n.rememberAckReport(previous, job)
				n.enqueue(job)
				return nil
			}
		}
		for _, cached := range n.ackReports {
			if cached.version == envelope.Version && cached.kind == envelope.Kind && cached.nodeID == envelope.NodeId && cached.pipelineID == envelope.PipelineId && cached.revision == envelope.Revision && bytes.Equal(cached.payload, envelope.PayloadBytes()) {
				n.enqueue(cached.job)
				return nil
			}
		}
	}
	if err := n.persistPublication(route, envelope, n.config.GetMessageKey(), ""); err != nil {
		return err
	}
	if ack {
		n.rememberAckReport(envelope, n.state.Outbox[envelope.Id])
	}
	return nil
}

func (n *runtimeOwner) rememberAckReport(envelope *runtimev1alpha1.Envelope, job journal.Publication) {
	size := len(envelope.PayloadBytes()) + len(job.Body)
	if size > maxAckReportBytes {
		return
	}
	for _, cached := range n.ackReports {
		if cached.job.ID == job.ID {
			return
		}
	}
	for len(n.ackReports) > 0 && (len(n.ackReports) >= maxAckReports || n.ackReportBytes+size > maxAckReportBytes) {
		old := n.ackReports[0]
		n.ackReportBytes -= len(old.payload) + len(old.job.Body)
		copy(n.ackReports, n.ackReports[1:])
		n.ackReports[len(n.ackReports)-1] = ackReport{}
		n.ackReports = n.ackReports[:len(n.ackReports)-1]
	}
	n.ackReports = append(n.ackReports, ackReport{kind: envelope.Kind, nodeID: envelope.NodeId, pipelineID: envelope.PipelineId, version: envelope.Version, revision: envelope.Revision, payload: append([]byte(nil), envelope.PayloadBytes()...), job: job})
	n.ackReportBytes += size
}

func sameAckReport(left, right *runtimev1alpha1.Envelope) bool {
	return left.Version == right.Version && left.Kind == right.Kind && left.NodeId == right.NodeId && left.PipelineId == right.PipelineId && left.Revision == right.Revision && bytes.Equal(left.PayloadBytes(), right.PayloadBytes())
}
