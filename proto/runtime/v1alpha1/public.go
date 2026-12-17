package v1alpha1

import (
	"google.golang.org/protobuf/proto"
)

// Public copies a snapshot and redacts its resource credentials. Settings are
// opaque values and must additionally be sanitized by their owning module.
func (x *Snapshot) Public() *Snapshot {
	if x == nil {
		return nil
	}
	out := proto.Clone(x).(*Snapshot)
	for i := range out.Sources {
		out.Sources[i] = out.Sources[i].Public()
	}
	for i := range out.Nodes {
		out.Nodes[i] = out.Nodes[i].Public()
	}
	for i := range out.Users {
		out.Users[i] = out.Users[i].Public()
	}
	for i := range out.NotificationReceivers {
		out.NotificationReceivers[i] = out.NotificationReceivers[i].Public()
	}
	for i := range out.Commands {
		if out.Commands[i] != nil {
			out.Commands[i].SourceConfig = nil
		}
	}
	// What a cycle that runs has found so far is for the Manager to finish it with. A reader sees where the cycle
	// is, and what the check knew before it: the records that it holds can be as many as a check may hold, and the
	// snapshot is read every few seconds.
	for _, state := range out.ConsistencyStates {
		if state.Cycle != nil {
			state.Cycle.Problems, state.Cycle.Tables = nil, nil
			// A repair says which commands it sends and how they went, and not the keys: they are rows of the business.
			if state.Cycle.Repair != nil {
				for _, command := range state.Cycle.Repair.Commands {
					command.Keys = nil
				}
			}
		}
	}
	return out
}
