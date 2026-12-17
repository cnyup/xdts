package manager

import (
	"errors"
	"net/http"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (m *Manager) editMapping(req *runtimev1alpha1.Request, createdID string, previous *runtimev1alpha1.Snapshot) (*corev1alpha1.Mapping, bool, error) {
	var value *corev1alpha1.Mapping
	var err error
	m.state.Snapshot.Mappings, value, err = resources.EditList(m.state.Snapshot.Mappings, req, createdID)
	if err != nil {
		return nil, false, err
	}
	if req.Method == http.MethodDelete {
		for _, pipeline := range previous.Pipelines {
			if slices.Contains(pipeline.MappingIds, req.Id) {
				return nil, false, errors.New("mapping is still referenced by a pipeline")
			}
		}
		return nil, false, nil
	}
	var before *corev1alpha1.Mapping
	for _, mapping := range previous.Mappings {
		if mapping.Id == value.Id {
			before = mapping
		}
	}
	for _, table := range []*corev1alpha1.TableConfig{value.SourceTable, value.TargetTable} {
		if table != nil && table.Name == "" {
			table.Name = "*"
		}
	}
	if value.ColumnMode == "" {
		value.ColumnMode = "INCLUDE"
	}
	if value.PullWeight == 0 {
		value.PullWeight = 5
	}
	if value.PushWeight == 0 {
		value.PushWeight = 5
	}
	executionChanged := before == nil || !equalMappingRules(before, value)
	configChanged := false
	if executionChanged {
		for _, pipeline := range previous.Pipelines {
			if slices.Contains(pipeline.MappingIds, value.Id) {
				if err := m.ensurePipelineStopped(pipeline); err != nil {
					return nil, false, err
				}
				configChanged = true
			}
		}
	}
	return iproto.CloneMessage(value), configChanged, nil
}

func equalMappingRules(before, after *corev1alpha1.Mapping) bool {
	a, b := before.DeepCopy(), after.DeepCopy()
	a.Name, a.Description, b.Name, b.Description = "", "", "", ""
	return proto.Equal(a, b)
}
