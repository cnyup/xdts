package manager

import (
	"net/http"
	"slices"
	"testing"
	"time"

	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const testNodeSecret = "0123456789abcdef"

func TestPipelineConfigurationAcknowledgementsAreIndependent(t *testing.T) {
	m := Manager{state: statemodel.State{Snapshot: statemodel.NewSnapshot(), NodeSecrets: map[string]string{"node": testNodeSecret}}}
	s := m.state.Snapshot
	node := &corev1alpha1.Node{Id: "node", Enabled: true, System: &corev1alpha1.SystemInfo{Capabilities: []string{runtimev1alpha1.CapabilityPipelineConfiguration}}}
	legacy := &corev1alpha1.Node{Id: "legacy", Enabled: true, ConfigRevision: 2}
	s.Nodes = append(s.Nodes, node, legacy)
	channel := &corev1alpha1.Channel{Id: "channel", Status: "STOP"}
	s.Channels = append(s.Channels, channel)
	blocked := &corev1alpha1.Pipeline{Id: "blocked", ChannelId: channel.Id, SelectNodes: []string{node.Id}, Parameters: &corev1alpha1.PipelineParameters{}}
	ready := &corev1alpha1.Pipeline{Id: "ready", ChannelId: channel.Id, SelectNodes: []string{node.Id}, LoadNodes: []string{legacy.Id}, Parameters: &corev1alpha1.PipelineParameters{}}
	s.Pipelines = append(s.Pipelines, blocked, ready)
	m.archivePipelineConfiguration(&runtimev1alpha1.PipelineConfig{Pipeline: blocked, Channel: &corev1alpha1.Channel{Id: channel.Id, Status: "START"}}, 1)
	m.archivePipelineConfiguration(&runtimev1alpha1.PipelineConfig{Pipeline: blocked, Channel: channel}, 2)
	m.archivePipelineConfiguration(&runtimev1alpha1.PipelineConfig{Pipeline: ready, Channel: channel}, 2)
	s.Revision = 3
	s.Statuses = append(s.Statuses, &telemetryv1alpha1.NodeStatus{NodeId: node.Id, PipelineId: ready.Id, Stage: "SELECT", Status: "RUNNING"})
	m.state.Outbox = append(m.state.Outbox, statemodel.OutboundMessage{Kind: runtimev1alpha1.KindConfig, NodeID: node.Id, Revision: s.Revision})
	if err := m.ensurePipelineStopped(ready); err == nil {
		t.Fatal("pipeline was considered drained before it acknowledged")
	}
	now := time.Now().UTC()
	send := func(pipelineID, phase, batch string, revision uint64, at time.Time) (*runtimev1alpha1.Response, bool) {
		t.Helper()
		ack := &runtimev1alpha1.Ack{Id: "config", Revision: revision, PipelineConfiguration: &runtimev1alpha1.PipelineConfigurationObservation{Phase: phase, BlockingBatchId: batch}}
		envelope, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindConfigAck, node.Id, pipelineID, revision, ack)
		if err != nil {
			t.Fatal(err)
		}
		envelope.At = metav1.Timestamp(at)
		body, err := envelope.Encode(testNodeSecret)
		if err != nil {
			t.Fatal(err)
		}
		return m.handleWireReport(body)
	}
	if response, changed := send(blocked.Id, "BLOCKED", "batch", 3, now); response.Status != http.StatusOK || !changed {
		t.Fatalf("blocked report was not accepted: %v", response)
	}
	if response, changed := send(ready.Id, "APPLIED", "", 2, now); response.Status != http.StatusOK || !changed {
		t.Fatalf("ready report was not accepted: %v", response)
	}
	if node.ConfigRevision != 0 || len(m.state.Outbox) != 1 {
		t.Fatal("scoped ACK changed the Node aggregate ACK or retired its configuration outbox")
	}
	if err := m.ensurePipelineStopped(ready); err != nil {
		t.Fatalf("healthy mixed-version pipeline did not pass the drain guard: %v", err)
	}
	if err := m.ensurePipelineStopped(blocked); err == nil {
		t.Fatal("blocked pipeline passed the drain guard")
	}
	node.ConfigRevision = s.Revision
	if err := m.ensurePipelineStopped(blocked); err == nil {
		t.Fatal("aggregate ACK overrode a scoped blocker")
	}
	if response, changed := send(ready.Id, "DRAINING", "", 2, now.Add(-time.Second)); response.Status != http.StatusOK || changed {
		t.Fatalf("stale report changed the applied observation: %v", response)
	}
	if response, changed := send(ready.Id, "APPLYING", "", 3, now.Add(time.Second)); response.Status != http.StatusOK || !changed {
		t.Fatalf("same-configuration higher revision was not observed: %v", response)
	}
	if err := m.ensurePipelineStopped(ready); err != nil {
		t.Fatalf("unrelated revision invalidated the healthy pipeline: %v", err)
	}
	if response, changed := send("unknown", "APPLIED", "", 3, now); response.Status != http.StatusBadRequest || changed {
		t.Fatalf("foreign pipeline acknowledged: %v", response)
	}
	view := m.pipelineStatusView()
	index := slices.IndexFunc(view, func(status *telemetryv1alpha1.NodeStatus) bool {
		return status.Stage == configurationStage && status.PipelineId == blocked.Id
	})
	if index < 0 || view[index].DesiredConfigRevision != 2 || view[index].BlockingBatchId != "batch" {
		t.Fatalf("missing blocker and desired revision: %v", view)
	}
	s.Revision++
	m.archivePipelineConfiguration(&runtimev1alpha1.PipelineConfig{Pipeline: ready, Channel: &corev1alpha1.Channel{Id: channel.Id, Status: "PAUSE"}}, s.Revision)
	if err := m.ensurePipelineStopped(ready); err == nil {
		t.Fatal("old APPLIED report satisfied the new configuration")
	}
}
