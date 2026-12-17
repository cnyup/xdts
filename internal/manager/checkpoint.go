package manager

import (
	"errors"
	"fmt"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// validatePipelineCheckpoint prevents clients from claiming or discarding committed state.
func (m *Manager) validatePipelineCheckpoint(value, before *corev1alpha1.Pipeline) error {
	if before != nil {
		if value.CheckpointInitialized != before.CheckpointInitialized {
			return errors.New("checkpoint initialization is owned by the manager")
		}
	} else if value.CheckpointInitialized {
		return errors.New("new pipeline cannot claim an initialized checkpoint")
	}
	return nil
}

func (m *Manager) markCheckpointInitialized(pipelineID string) error {
	for _, command := range m.state.Snapshot.Commands {
		if command.PipelineId == pipelineID && isFullSyncAction(command.Action) && isActiveCommand(command.Status) {
			return nil
		}
	}
	for i := range m.state.Snapshot.Pipelines {
		pipeline := m.state.Snapshot.Pipelines[i]
		if pipeline.Id != pipelineID || pipeline.CheckpointInitialized {
			continue
		}
		if m.state.Snapshot.Revision == ^uint64(0) {
			return fmt.Errorf("configuration revision exhausted")
		}
		pipeline.CheckpointInitialized = true
		m.state.Snapshot.Revision++
		return m.queueNodeConfigurations()
	}
	return nil
}
