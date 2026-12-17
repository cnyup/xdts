package node

import (
	"bytes"
	"errors"

	"xdts.io/mysql/internal/node/journal"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	maxClaimReports     = 64
	maxClaimReportBytes = 2 << 20
)

// Only the owner uses this cache. Payload and signed publication bodies remain
// immutable, including after the peer receipt removes the durable outbox job.
type claimReport struct {
	version            uint32
	nodeID, pipelineID string
	revision           uint64
	route, token       string
	payload            []byte
	job                journal.Publication
}

func (r claimReport) size() int {
	return len(r.nodeID) + len(r.pipelineID) + len(r.route) + len(r.token) + len(r.payload) + len(r.job.Body)
}

func (r claimReport) matches(route, token string, envelope *runtimev1alpha1.Envelope, payload []byte) bool {
	return r.version == envelope.Version && r.nodeID == envelope.NodeId && r.pipelineID == envelope.PipelineId && r.revision == envelope.Revision && r.route == route && r.token == token && bytes.Equal(r.payload, payload)
}

func (n *runtimeOwner) persistClaimReport(route string, envelope *runtimev1alpha1.Envelope, token string) error {
	payload, err := claimReportPayload(envelope)
	if err != nil {
		return err
	}
	for _, job := range n.state.Outbox {
		if job.Route != route || job.BatchID != "" {
			continue // Never decode a retained data batch looking for a reply.
		}
		previous, err := runtimev1alpha1.DecodeEnvelope(job.Body)
		if err != nil || previous.Version != envelope.Version || previous.Kind != envelope.Kind || previous.NodeId != envelope.NodeId || previous.PipelineId != envelope.PipelineId || previous.Revision != envelope.Revision || !previous.Verify(token) {
			continue
		}
		previousPayload, err := claimReportPayload(previous)
		if err != nil || !bytes.Equal(previousPayload, payload) {
			continue
		}
		n.rememberClaimReport(route, token, previous, previousPayload, job)
		n.enqueue(job)
		return nil
	}
	for _, cached := range n.claimReports {
		if cached.matches(route, token, envelope, payload) {
			n.enqueue(cached.job)
			return nil
		}
	}
	if err := n.persistPublication(route, envelope, token, ""); err != nil {
		return err
	}
	n.rememberClaimReport(route, token, envelope, payload, n.state.Outbox[envelope.Id])
	return nil
}

func (n *runtimeOwner) rememberClaimReport(route, token string, envelope *runtimev1alpha1.Envelope, payload []byte, job journal.Publication) {
	report := claimReport{version: envelope.Version, nodeID: envelope.NodeId, pipelineID: envelope.PipelineId, revision: envelope.Revision, route: route, token: token, payload: payload, job: job}
	size := report.size()
	if size > maxClaimReportBytes {
		return
	}
	for _, cached := range n.claimReports {
		if cached.job.ID == job.ID && cached.matches(route, token, envelope, payload) && bytes.Equal(cached.job.Body, job.Body) {
			return
		}
	}
	for len(n.claimReports) > 0 && (len(n.claimReports) >= maxClaimReports || n.claimReportBytes+size > maxClaimReportBytes) {
		old := n.claimReports[0]
		n.claimReportBytes -= old.size()
		copy(n.claimReports, n.claimReports[1:])
		n.claimReports[len(n.claimReports)-1] = claimReport{}
		n.claimReports = n.claimReports[:len(n.claimReports)-1]
	}
	report.payload = append([]byte(nil), payload...)
	n.claimReports = append(n.claimReports, report)
	n.claimReportBytes += size
}

// claimReportPayload normalizes the response ID while preserving claim correlation.
//
// Normalize only the response ID; correlation and the entire committed baseline
// remain significant. Refuse lossy round trips so unknown protobuf fields cannot
// accidentally be treated as a known, equivalent response.
func claimReportPayload(envelope *runtimev1alpha1.Envelope) ([]byte, error) {
	if envelope.Kind != runtimev1alpha1.KindControl {
		return nil, errors.New("claim report requires a control response")
	}
	var response = &runtimev1alpha1.PipelineControl{}
	if err := envelope.DecodePayload(response); err != nil {
		return nil, err
	}
	if (response.Kind != "CLAIM_ACK" && response.Kind != "CLAIM_REJECT") || !metav1.ValidID(response.CorrelationId) || response.Committed == nil {
		return nil, errors.New("invalid claim response")
	}
	canonical, err := runtimev1alpha1.NewEnvelope(envelope.Kind, envelope.NodeId, envelope.PipelineId, envelope.Revision, response)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical.PayloadBytes(), envelope.PayloadBytes()) {
		return nil, errors.New("claim response contains unrecognized fields")
	}
	response.Id = ""
	canonical, err = runtimev1alpha1.NewEnvelope(envelope.Kind, envelope.NodeId, envelope.PipelineId, envelope.Revision, response)
	return canonical.PayloadBytes(), err
}
