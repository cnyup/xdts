package node

import (
	"maps"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// rollbackSnapshot deep-copies mutable runtime state. Immutable batches, prepared bodies and
// archived configurations are shared so dirty checks can compare pointers.
func (s RuntimeState) rollbackSnapshot() (RuntimeState, error) {
	pending, windows, history := s.Pending, s.Windows, s.History
	s.Pending, s.Windows, s.History = nil, nil, nil
	copied := *s.DeepCopy()
	if history != nil {
		copied.History = make(map[uint64]*runtimev1alpha1.RuntimeConfig, len(history))
		maps.Copy(copied.History, history)
	}
	if pending != nil {
		copied.Pending = make(map[string]*datav1alpha1.DataBatch, len(pending))
		maps.Copy(copied.Pending, pending)
	}
	if windows != nil {
		copied.Windows = make(map[string][]PendingWindowBatch, len(windows))
		for key, entries := range windows {
			if entries != nil {
				entries = append([]PendingWindowBatch{}, entries...)
			}
			copied.Windows[key] = entries
		}
	}
	return copied, nil
}
