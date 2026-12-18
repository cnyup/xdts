package manager

import (
	"errors"
	"slices"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

var errTargetOrderDrain = errors.New("drain target-ordered windows with compatible nodes before changing the load mode")

func supportsTargetOrder(node *corev1alpha1.Node) bool {
	return slices.Contains(node.GetSystem().GetCapabilities(), runtimev1alpha1.CapabilityTargetOrderedSETL)
}

// targetOrderCapability distinguishes an explicitly incompatible node from an
// unavailable node, whose absence cannot change the pipeline's archived mode.
func (m *Manager) targetOrderCapability(pipeline *corev1alpha1.Pipeline) (supported, incompatible bool) {
	nodes := pipelineNodes(pipeline)
	supported = len(nodes) != 0
	for _, id := range nodes {
		index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id })
		if index < 0 {
			supported = false
			continue
		}
		node := m.state.Snapshot.Nodes[index]
		if !node.Enabled || node.Status != "ONLINE" || node.System == nil {
			supported = false
			continue
		}
		if !supportsTargetOrder(node) {
			supported, incompatible = false, true
		}
	}
	return supported, incompatible
}

func (m *Manager) targetOrderOnStart(channelID string) (map[string]bool, error) {
	s := m.state.Snapshot
	changes := make(map[string]bool)
	for _, pipeline := range s.Pipelines {
		if pipeline.ChannelId != channelID {
			continue
		}
		archive := m.configurationAt(pipeline.Id, s.Revision)
		if archive == nil {
			continue
		}
		current := archive.GetConfig().GetTargetOrdered()
		supported, incompatible := m.targetOrderCapability(pipeline)
		parallel := pipeline.GetParameters().GetParallelism() > 1
		next := current
		if incompatible || !parallel {
			next = false
		} else if supported {
			next = true
		}
		if next == current {
			continue
		}
		if err := m.ensurePipelineStopped(pipeline); err != nil {
			if current && incompatible {
				return nil, errTargetOrderDrain
			}
			continue
		}
		changes[pipeline.Id] = next
	}
	return changes, nil
}

// The ordering mode is an immutable part of the pipeline revision. A new
// capability takes effect on creation or after an explicit START following a drain.
func (m *Manager) archiveTargetOrderChanges(changes map[string]bool) error {
	if len(changes) == 0 {
		return nil
	}
	s := m.state.Snapshot
	for _, pipeline := range s.Pipelines {
		ordered, changed := changes[pipeline.Id]
		if !changed {
			continue
		}
		config, err := m.pipelineConfiguration(pipeline)
		if err != nil {
			return err
		}
		config.TargetOrdered = ordered
		m.archivePipelineConfiguration(config, s.Revision)
	}
	return nil
}
