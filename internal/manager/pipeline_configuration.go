package manager

import (
	"net/http"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/internal/manager/validation"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const configurationStage = "CONFIGURATION"

func pipelineNodes(pipeline *corev1alpha1.Pipeline) []string {
	nodes := slices.Clone(pipeline.SelectNodes)
	for _, group := range [][]string{pipeline.ExtractNodes, pipeline.LoadNodes} {
		for _, id := range group {
			if !slices.Contains(nodes, id) {
				nodes = append(nodes, id)
			}
		}
	}
	return nodes
}

func supportsPipelineConfiguration(node *corev1alpha1.Node) bool {
	return slices.Contains(node.GetSystem().GetCapabilities(), runtimev1alpha1.CapabilityPipelineConfiguration)
}

func (m *Manager) pipelineConfigurationObservation(nodeID, pipelineID string) *telemetryv1alpha1.NodeStatus {
	for _, status := range m.state.Snapshot.Statuses {
		if status.Stage == configurationStage && status.NodeId == nodeID && status.PipelineId == pipelineID {
			return status
		}
	}
	return nil
}

func (m *Manager) pipelineConfigurationApplied(node *corev1alpha1.Node, pipelineID string, revision uint64) (applied, scoped bool) {
	observation := m.pipelineConfigurationObservation(node.Id, pipelineID)
	if observation == nil {
		// An aggregate ACK proves every assignment applied. It can predate
		// scoped receipts after a Manager upgrade.
		return node.ConfigRevision >= revision, false
	}
	if observation.AppliedConfigRevision < revision {
		return false, true
	}
	unchangedUpdate := observation.Status == "APPLYING" && observation.ConfigRevision > observation.AppliedConfigRevision
	if observation.Status != "APPLIED" && !unchangedUpdate {
		return false, true
	}
	// Other pipelines can advance the global revision while this
	// configuration remains in force.
	required := m.configurationAt(pipelineID, revision)
	observed := m.configurationAt(pipelineID, observation.AppliedConfigRevision)
	if required == nil || observed == nil || !proto.Equal(observed.Config, required.Config) {
		return false, true
	}
	if unchangedUpdate {
		next := m.configurationAt(pipelineID, observation.ConfigRevision)
		return next != nil && proto.Equal(next.Config, observed.Config), true
	}
	return true, true
}

func (m *Manager) recordPipelineConfiguration(e *runtimev1alpha1.Envelope, ack *runtimev1alpha1.Ack, node *corev1alpha1.Node) (*runtimev1alpha1.Response, bool) {
	report := ack.PipelineConfiguration
	if ack.Success || !metav1.ValidID(ack.Id) || !metav1.ValidID(e.PipelineId) || ack.Revision != e.Revision || ack.Revision == 0 ||
		!slices.Contains([]string{"APPLYING", "DRAINING", "BLOCKED", "APPLIED"}, report.Phase) ||
		report.BlockingBatchId != "" && !metav1.ValidID(report.BlockingBatchId) {
		return resources.Failure(http.StatusBadRequest, "invalid pipeline configuration observation"), false
	}
	if ack.Revision > m.state.Snapshot.Revision {
		return resources.Failure(http.StatusConflict, "configuration acknowledgment exceeds manager revision"), false
	}
	archive := m.configurationAt(e.PipelineId, ack.Revision)
	if archive == nil || !validation.NodeOwnsPipelineStage(archive.Config.Pipeline, node.Id, "PIPELINE") {
		return resources.Failure(http.StatusBadRequest, "invalid pipeline configuration observation ownership"), false
	}
	ok := func() *runtimev1alpha1.Response {
		return resources.Success(http.StatusOK, &apiv1alpha1.OperationResult{Ok: true})
	}
	if !node.Enabled || !validation.NodeOwnsPipeline(m.state.Snapshot, node.Id, e.PipelineId) {
		return ok(), false
	}
	if report.Phase == "APPLIED" && archive.Config.TargetOrdered && !supportsTargetOrder(node) {
		return ok(), false
	}
	at := metav1.Time(e.At)
	if at.Year() < 1000 || at.Year() > 9999 {
		return resources.Failure(http.StatusBadRequest, "invalid configuration observation timestamp"), false
	}
	statuses := m.state.Snapshot.Statuses
	index := slices.IndexFunc(statuses, func(status *telemetryv1alpha1.NodeStatus) bool {
		return status.Stage == configurationStage && status.PipelineId == e.PipelineId && status.NodeId == node.Id
	})
	applied := uint64(0)
	if index >= 0 {
		previous := statuses[index]
		if previous.ConfigRevision > ack.Revision || previous.ConfigRevision == ack.Revision && !at.After(metav1.Time(previous.At)) {
			return ok(), false
		}
		applied = previous.AppliedConfigRevision
	}
	if report.Phase == "APPLIED" {
		applied = ack.Revision
	}
	status := &telemetryv1alpha1.NodeStatus{
		NodeId: node.Id, PipelineId: e.PipelineId, Stage: configurationStage, Status: report.Phase,
		Message: strings.ToValidUTF8(truncateReportMessage(report.Message), ""), At: e.At, ConfigRevision: ack.Revision,
		AppliedConfigRevision: applied, BlockingBatchId: report.BlockingBatchId,
	}
	if index < 0 {
		m.state.Snapshot.Statuses = append(statuses, status)
	} else {
		statuses[index] = status
	}
	return ok(), true
}

// Configuration readiness persists for each assignment alongside live status.
// Removing an assignment also removes its independent observation.
func (m *Manager) prunePipelineConfigurationObservations() {
	s := m.state.Snapshot
	activeNodes := make(map[string]bool, len(s.Nodes))
	for _, node := range s.Nodes {
		activeNodes[node.Id] = node.Enabled
	}
	pipelines := make(map[string]*corev1alpha1.Pipeline, len(s.Pipelines))
	for _, pipeline := range s.Pipelines {
		pipelines[pipeline.Id] = pipeline
	}
	s.Statuses = slices.DeleteFunc(s.Statuses, func(status *telemetryv1alpha1.NodeStatus) bool {
		if status.Stage != configurationStage {
			return false
		}
		pipeline := pipelines[status.PipelineId]
		return pipeline == nil || !activeNodes[status.NodeId] || !validation.NodeOwnsPipelineStage(pipeline, status.NodeId, "PIPELINE")
	})
}

// A freshly running legacy binary can only send node-wide ACKs. A delayed
// pre-upgrade heartbeat cannot clear a newer scoped observation.
func (m *Manager) retireLegacyNodeObservations(node *corev1alpha1.Node, revision uint64, at time.Time) bool {
	s := m.state.Snapshot
	before := len(s.Statuses)
	s.Statuses = slices.DeleteFunc(s.Statuses, func(status *telemetryv1alpha1.NodeStatus) bool {
		return status.Stage == configurationStage && status.NodeId == node.Id && status.ConfigRevision <= revision && at.After(metav1.Time(status.At))
	})
	if len(s.Statuses) == before {
		return false
	}
	node.ConfigRevision = 0
	return true
}

// pipelineStatusView fills the desired version from the current distributed
// specification. Awaiting a new revision is visible even before a Node reports.
func (m *Manager) pipelineStatusView() []*telemetryv1alpha1.NodeStatus {
	s := m.state.Snapshot
	statuses := make([]*telemetryv1alpha1.NodeStatus, 0, len(s.Statuses))
	type assignment struct{ pipeline, node string }
	observations := make(map[assignment]*telemetryv1alpha1.NodeStatus)
	for _, status := range s.Statuses {
		if status.Stage == configurationStage {
			observations[assignment{status.PipelineId, status.NodeId}] = status
		} else {
			statuses = append(statuses, status)
		}
	}
	archives := make(map[string][]*runtimev1alpha1.PipelineConfigRevision, len(s.Pipelines))
	for _, archived := range m.state.Configurations {
		id := archived.Config.Pipeline.Id
		archives[id] = append(archives[id], archived)
	}
	effective := func(pipelineID string, revision uint64) uint64 {
		var effective uint64
		for _, archived := range archives[pipelineID] {
			if archived.Revision <= revision {
				effective = max(effective, archived.Revision)
			}
		}
		return effective
	}
	nodes := make(map[string]*corev1alpha1.Node, len(s.Nodes))
	for _, node := range s.Nodes {
		nodes[node.Id] = node
	}
	for _, pipeline := range s.Pipelines {
		revision := effective(pipeline.Id, s.Revision)
		if revision == 0 {
			continue
		}
		for _, nodeID := range pipelineNodes(pipeline) {
			node := nodes[nodeID]
			report := observations[assignment{pipeline.Id, nodeID}]
			if node == nil || !node.Enabled || report == nil && !supportsPipelineConfiguration(node) {
				continue
			}
			status := &telemetryv1alpha1.NodeStatus{NodeId: nodeID, PipelineId: pipeline.Id, Stage: configurationStage, Status: "APPLYING"}
			if report != nil {
				status = report.DeepCopy()
				status.AppliedConfigRevision = effective(pipeline.Id, status.AppliedConfigRevision)
				if status.ConfigRevision < revision {
					status.Status, status.Message, status.BlockingBatchId = "APPLYING", "", ""
				}
			} else if node.ConfigRevision >= revision {
				status.Status, status.AppliedConfigRevision = "APPLIED", revision
			}
			status.DesiredConfigRevision = revision
			statuses = append(statuses, status)
		}
	}
	return statuses
}
