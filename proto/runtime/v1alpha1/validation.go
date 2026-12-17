package v1alpha1

import (
	"errors"
	"fmt"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// ValidateAssignments also checks immutable history, which remains
// executable while old data batches are being drained.
func (x *RuntimeConfig) ValidateAssignments() error {
	if x == nil {
		return errors.New("runtime configuration is required")
	}
	for _, pc := range x.Pipelines {
		if err := pc.GetPipeline().ValidateNodes(); err != nil {
			return fmt.Errorf("pipeline %s: %w", pc.GetPipeline().GetId(), err)
		}
	}
	for _, archive := range x.History {
		if err := archive.GetConfig().GetPipeline().ValidateNodes(); err != nil {
			return fmt.Errorf("pipeline %s history revision %d: %w", archive.GetConfig().GetPipeline().GetId(), archive.GetRevision(), err)
		}
	}
	return nil
}

// ValidateSourceOwnership checks configured endpoints and the stage
// assignments derived from their owning nodes.
func (x *PipelineConfig) ValidateSourceOwnership() error {
	if x == nil || x.Pipeline == nil {
		return errors.New("pipeline config is required")
	}
	p := x.Pipeline
	if len(p.MappingIds) < 1 || len(p.MappingIds) > 500 {
		return errors.New("pipeline requires 1 to 500 mappings")
	}
	seen := make(map[string]bool, len(p.MappingIds))
	for _, id := range p.MappingIds {
		if !metav1.ValidID(id) || seen[id] {
			return errors.New("pipeline mapping references must be valid and unique")
		}
		seen[id] = true
	}
	if len(x.Pairs) == 0 {
		return errors.New("pipeline mapping requires at least one rule")
	}
	if !metav1.ValidID(p.SourceId) || !metav1.ValidID(p.TargetId) {
		return errors.New("pipeline source and target are required")
	}
	if err := p.ValidateNodes(); err != nil {
		return err
	}
	for _, pair := range x.Pairs {
		if pair == nil || pair.Pair == nil || pair.Source == nil || pair.Target == nil {
			return errors.New("mapping endpoints are required")
		}
		if pair.Source.Id != p.SourceId || pair.Target.Id != p.TargetId {
			return errors.New("pipeline mapping must use its configured source and target")
		}
		if pair.Source.NodeId != p.SelectNodes[0] || pair.Target.NodeId != p.LoadNodes[0] {
			return errors.New("pipeline nodes must match source and target owners")
		}
	}
	return nil
}
