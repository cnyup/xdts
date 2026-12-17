package manager

import (
	"slices"

	statemodel "xdts.io/mysql/internal/manager/state"
)

// copyStateForRollback stays inside the Manager owner. Archived
// configurations and encoded outbox bodies are immutable after insertion;
// their outer slices are copied so appends, trims and rollback cannot change
// membership or the mutable outbox dispatch metadata in the saved snapshot.
// All other state retains the ordinary independent deep-copy contract. Never
// use this snapshot to transfer ownership to another goroutine or module.
func (m *Manager) copyStateForRollback() (statemodel.State, error) {
	state := m.state
	state.Configurations, state.Outbox = nil, nil
	copy := state.DeepCopy()
	copy.Configurations = slices.Clone(m.state.Configurations)
	copy.Outbox = slices.Clone(m.state.Outbox)
	return *copy, nil
}
