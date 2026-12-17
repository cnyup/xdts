package node

import (
	"cmp"
	"errors"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// historicalPipeline retrieves the configuration in effect at revision for replay.
// The caller checks current assignments and rejects revisions ahead of the node.
func (n *runtimeOwner) historicalPipeline(id string, revision uint64) (*runtimev1alpha1.PipelineConfig, bool) {
	var inForce *runtimev1alpha1.PipelineConfig
	var started uint64
	for at, entry := range n.state.History {
		if at > revision || (inForce != nil && at <= started) {
			continue
		}
		for _, pc := range entry.GetPipelines() {
			if pc.GetPipeline().GetId() == id {
				inForce, started = pc, at
				break
			}
		}
	}
	return inForce, inForce != nil
}

// checkHistory rejects out-of-range revisions and conflicting histories.
func (n *runtimeOwner) checkHistory(cfg *runtimev1alpha1.RuntimeConfig) error {
	for _, archive := range cfg.History {
		if archive == nil || archive.Revision == 0 || archive.Revision >= cfg.Revision {
			return transport.Permanent(errors.New("invalid historical configuration revision"))
		}
		if known, exists := n.pipeline(archive.GetConfig().GetPipeline().GetId(), archive.Revision); exists && !proto.Equal(known, archive.Config) {
			return transport.Permanent(errors.New("historical pipeline configuration was modified"))
		}
	}
	return nil
}

// recordHistory merges the previous pipeline configuration with newly received archives.
func (n *runtimeOwner) recordHistory(old *runtimev1alpha1.RuntimeConfig, archives []*runtimev1alpha1.PipelineConfigRevision) {
	type version struct {
		revision uint64
		config   *runtimev1alpha1.PipelineConfig
	}
	versions := make([]version, 0, len(archives))
	for _, archive := range archives {
		versions = append(versions, version{revision: archive.Revision, config: archive.Config})
	}
	if old != nil && old.Revision > 0 {
		for _, pc := range old.Pipelines {
			versions = append(versions, version{revision: old.Revision, config: pc})
		}
	}
	// What an entry says is judged against the entries before it.
	slices.SortStableFunc(versions, func(a, b version) int { return cmp.Compare(a.revision, b.revision) })
	if n.state.History == nil {
		n.state.History = make(map[uint64]*runtimev1alpha1.RuntimeConfig)
	}
	for _, v := range versions {
		if known, exists := n.historicalPipeline(v.config.GetPipeline().GetId(), v.revision); exists && proto.Equal(known, v.config) {
			continue
		}
		next := &runtimev1alpha1.RuntimeConfig{NodeId: n.config.GetId(), Revision: v.revision}
		for _, existing := range n.state.History[v.revision].GetPipelines() {
			if existing.GetPipeline().GetId() != v.config.GetPipeline().GetId() {
				next.Pipelines = append(next.Pipelines, existing)
			}
		}
		next.Pipelines = append(next.Pipelines, v.config.DeepCopy())
		n.state.History[v.revision] = next
	}
	n.compactHistory()
}

// compactHistory drops consecutive duplicates and omits standalone data source credentials.
// Changed entries are replaced so rollback snapshots keep their original values.
func (n *runtimeOwner) compactHistory() {
	if len(n.state.History) == 0 {
		return
	}
	inForce := make(map[string]*runtimev1alpha1.PipelineConfig)
	compact := make(map[uint64]*runtimev1alpha1.RuntimeConfig, len(n.state.History))
	for _, revision := range slices.Sorted(maps.Keys(n.state.History)) {
		entry := n.state.History[revision]
		kept := make([]*runtimev1alpha1.PipelineConfig, 0, len(entry.GetPipelines()))
		for _, pc := range entry.GetPipelines() {
			id := pc.GetPipeline().GetId()
			if previous, exists := inForce[id]; exists && proto.Equal(previous, pc) {
				continue
			}
			inForce[id] = pc
			kept = append(kept, pc)
		}
		switch {
		case len(kept) == 0:
		case len(kept) == len(entry.Pipelines) && len(entry.Sources) == 0 && len(entry.History) == 0:
			compact[revision] = entry
		default:
			compact[revision] = &runtimev1alpha1.RuntimeConfig{NodeId: entry.NodeId, Revision: revision, Pipelines: kept}
		}
	}
	n.state.History = compact
}
