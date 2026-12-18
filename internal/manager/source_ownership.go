package manager

import (
	"errors"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// bindPipelineSources runs before node normalization. Explicit node
// fields may agree with derived assignments, but cannot override endpoint owners.
func (m *Manager) bindPipelineSources(p *corev1alpha1.Pipeline, before *corev1alpha1.Pipeline) error {
	if p.SourceId == "" || p.TargetId == "" {
		return errors.New("pipeline requires explicit source and target data sources")
	}
	if before != nil && (before.SourceId != "" || before.TargetId != "") && (before.SourceId != p.SourceId || before.TargetId != p.TargetId) {
		if before.CheckpointInitialized || before.Parameters.PositionEpoch != 0 || before.Parameters.StartPosition.GetFile() != "" || before.Parameters.StartPosition.GetGtid() != "" {
			return errors.New("pipeline endpoint identity is initialized; create a new stopped pipeline")
		}
		if err := m.ensureOwnershipEditStopped(before); err != nil {
			return err
		}
	}
	source, sourceOK := dataSourceByID(m.state.Snapshot, p.SourceId)
	target, targetOK := dataSourceByID(m.state.Snapshot, p.TargetId)
	if !sourceOK || !targetOK || source.NodeId == "" || target.NodeId == "" {
		return errors.New("pipeline requires existing source and target with assigned nodes")
	}
	if before != nil && len(before.LoadNodes) == 1 && before.LoadNodes[0] != target.NodeId {
		return errors.New("pipeline load node owns its checkpoint; create a new pipeline to change it")
	}
	for _, assignment := range []struct {
		actual   []string
		expected string
	}{{p.SelectNodes, source.NodeId}, {p.ExtractNodes, source.NodeId}, {p.LoadNodes, target.NodeId}} {
		if len(assignment.actual) > 0 && !slices.Equal(assignment.actual, []string{assignment.expected}) {
			return errors.New("pipeline node assignment conflicts with endpoint ownership")
		}
	}
	p.SelectNodes, p.ExtractNodes, p.LoadNodes = []string{source.NodeId}, []string{source.NodeId}, []string{target.NodeId}
	_, sourceCommandGC := source.Properties[database.AtomicCommandReceiptGCProperty]
	_, targetCommandGC := target.Properties[database.AtomicCommandReceiptGCProperty]
	if sourceCommandGC || targetCommandGC {
		return m.ensureAtomicReceiptNodes(true, true, source.NodeId, target.NodeId)
	}
	_, sourceGC := source.Properties[database.AtomicReceiptGCProperty]
	_, targetGC := target.Properties[database.AtomicReceiptGCProperty]
	if sourceGC || targetGC {
		return m.ensureAtomicReceiptNodes(true, false, source.NodeId, target.NodeId)
	}
	if source.Properties[database.AtomicReceiptSchemaProperty] != "" || target.Properties[database.AtomicReceiptSchemaProperty] != "" {
		return m.ensureAtomicReceiptNodes(false, false, source.NodeId, target.NodeId)
	}
	return nil
}

func (m *Manager) ensureAtomicReceiptNodes(gc, commandGC bool, ids ...string) error {
	for _, id := range ids {
		index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id })
		if index < 0 {
			return errors.New("all nodes using this datasource must support atomic load receipts")
		}
		capabilities := m.state.Snapshot.Nodes[index].GetSystem().GetCapabilities()
		if !slices.Contains(capabilities, runtimev1alpha1.CapabilityAtomicLoadReceipt) {
			return errors.New("all nodes using this datasource must support atomic load receipts")
		}
		if gc && !slices.Contains(capabilities, runtimev1alpha1.CapabilityAtomicReceiptGC) {
			return errors.New("all nodes using this datasource must support atomic receipt collection")
		}
		if commandGC && !slices.Contains(capabilities, runtimev1alpha1.CapabilityAtomicCommandReceiptGC) {
			return errors.New("all nodes using this datasource must support command receipt collection")
		}
	}
	return nil
}

func (m *Manager) ensureOwnershipEditStopped(p *corev1alpha1.Pipeline) error {
	for _, channel := range m.state.Snapshot.Channels {
		if channel.Id == p.ChannelId && channel.Status != "STOP" {
			return errors.New("stop affected channel before changing synchronization fields")
		}
	}
	return m.ensurePipelineStopped(p)
}

func (m *Manager) ensureResourceEditStopped(sourceID string) error {
	for _, p := range m.state.Snapshot.Pipelines {
		if p.SourceId == sourceID || p.TargetId == sourceID {
			if err := m.ensureOwnershipEditStopped(p); err != nil {
				return err
			}
		}
	}
	for _, command := range m.state.Snapshot.Commands {
		if command.SourceId == sourceID && isActiveCommand(command.Status) {
			return errors.New("wait for active source commands before changing its connection")
		}
	}
	return nil
}

// sourceIdentityInitialized checks whether the checkpoint already binds the pipeline to its source.
func (m *Manager) sourceIdentityInitialized(sourceID string) bool {
	for _, pipeline := range m.state.Snapshot.Pipelines {
		if !pipeline.CheckpointInitialized && pipeline.Parameters.PositionEpoch == 0 && pipeline.Parameters.StartPosition.GetFile() == "" && pipeline.Parameters.StartPosition.GetGtid() == "" {
			continue
		}
		if pipeline.SourceId == sourceID || pipeline.TargetId == sourceID {
			return true
		}
	}
	return false
}

func sourceConnectionChanged(before, after *corev1alpha1.DataSource) bool {
	after = iproto.CloneMessage(after)
	before = iproto.CloneMessage(before)
	if !maps.Equal(before.Properties, after.Properties) {
		return true
	}
	before.Properties, after.Properties = nil, nil
	if before.Charset == "" {
		before.Charset = "utf8mb4"
	}
	if after.Charset == "" {
		after.Charset = "utf8mb4"
	}
	before.Name, after.Name = "", ""
	before.Description, after.Description = "", ""
	before.NodeId, after.NodeId = "", ""
	return !proto.Equal(before, after)
}

func dataSourceByID(s *runtimev1alpha1.Snapshot, id string) (*corev1alpha1.DataSource, bool) {
	for _, source := range s.Sources {
		if source.Id == id {
			return source, true
		}
	}
	return &corev1alpha1.DataSource{}, false
}

func sourceIdentityChanged(before, after *corev1alpha1.DataSource) bool {
	return before.Host != after.Host || before.Port != after.Port
}
