package manager

import (
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// checkScriptUpdate fences every consumer before changing a shared program.
// Descriptions and names do not change the program distributed to nodes.
func (m *Manager) checkScriptUpdate(previous *runtimev1alpha1.Snapshot, value *corev1alpha1.Script) (bool, error) {
	changed := false
	for _, script := range previous.Scripts {
		if script.Id == value.Id {
			changed = script.Script != value.Script || script.TimeoutMs != value.TimeoutMs
			break
		}
	}
	if !changed {
		return false, nil
	}
	affected := make(map[string]bool)
	for _, mapping := range previous.Mappings {
		if mapping.GetScriptId() == value.Id {
			affected[mapping.Id] = true
		}
	}
	used := false
	for _, pipeline := range previous.Pipelines {
		for _, mappingID := range pipeline.MappingIds {
			if affected[mappingID] {
				used = true
				if err := m.ensurePipelineStopped(pipeline); err != nil {
					return false, err
				}
			}
		}
	}
	return used, nil
}
