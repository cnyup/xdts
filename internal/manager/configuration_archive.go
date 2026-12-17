package manager

import (
	"cmp"
	"slices"

	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// configurationAt finds the last pipeline configuration at or before revision.
// Unrelated writes advance the global revision without creating a pipeline entry.
func (m *Manager) configurationAt(pipelineID string, revision uint64) *runtimev1alpha1.PipelineConfigRevision {
	var inForce *runtimev1alpha1.PipelineConfigRevision
	for _, version := range m.state.Configurations {
		if version.Config.GetPipeline().GetId() == pipelineID && version.Revision <= revision && (inForce == nil || version.Revision > inForce.Revision) {
			inForce = version
		}
	}
	return inForce
}

// archivePipelineConfiguration records the configuration a pipeline has at a revision, unless the
// version in force at it is the same, or the revision already has an entry of its own.
func (m *Manager) archivePipelineConfiguration(config *runtimev1alpha1.PipelineConfig, revision uint64) {
	inForce := m.configurationAt(config.GetPipeline().GetId(), revision)
	if inForce != nil && (inForce.Revision == revision || proto.Equal(inForce.Config, config)) {
		return
	}
	m.state.Configurations = append(m.state.Configurations, &runtimev1alpha1.PipelineConfigRevision{Revision: revision, Config: config.DeepCopy()})
}

// compactConfigurationArchives removes consecutive duplicates per pipeline.
// Retained entries remain immutable so rollback snapshots can share them.
func (m *Manager) compactConfigurationArchives() {
	byPipeline := make(map[string][]int)
	for i, version := range m.state.Configurations {
		id := version.Config.GetPipeline().GetId()
		byPipeline[id] = append(byPipeline[id], i)
	}
	redundant := make(map[int]bool)
	for _, indexes := range byPipeline {
		slices.SortStableFunc(indexes, func(a, b int) int {
			return cmp.Compare(m.state.Configurations[a].Revision, m.state.Configurations[b].Revision)
		})
		var kept *runtimev1alpha1.PipelineConfigRevision
		for _, i := range indexes {
			version := m.state.Configurations[i]
			if kept != nil && proto.Equal(kept.Config, version.Config) {
				redundant[i] = true
				continue
			}
			kept = version
		}
	}
	if len(redundant) == 0 {
		return
	}
	compact := make([]*runtimev1alpha1.PipelineConfigRevision, 0, len(m.state.Configurations)-len(redundant))
	for i, version := range m.state.Configurations {
		if !redundant[i] {
			compact = append(compact, version)
		}
	}
	m.state.Configurations = compact
}
