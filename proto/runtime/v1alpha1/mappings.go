package v1alpha1

import (
	"errors"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// ResolveMappings returns independently owned mappings in pipeline selection order.
func (x *Snapshot) ResolveMappings(pipeline *corev1alpha1.Pipeline) ([]*corev1alpha1.Mapping, error) {
	if x == nil || pipeline == nil || len(pipeline.MappingIds) < 1 || len(pipeline.MappingIds) > 500 {
		return nil, errors.New("pipeline requires 1 to 500 mappings")
	}
	available := make(map[string]*corev1alpha1.Mapping, len(x.Mappings))
	for _, value := range x.Mappings {
		if value != nil {
			available[value.Id] = value
		}
	}
	seen := make(map[string]bool, len(pipeline.MappingIds))
	selected := make([]*corev1alpha1.Mapping, 0, len(pipeline.MappingIds))
	for _, id := range pipeline.MappingIds {
		if seen[id] {
			return nil, errors.New("pipeline mapping references must be unique")
		}
		value := available[id]
		if value == nil {
			return nil, errors.New("pipeline mapping does not exist or remains referenced")
		}
		seen[id] = true
		selected = append(selected, value.DeepCopy())
	}
	return selected, nil
}
