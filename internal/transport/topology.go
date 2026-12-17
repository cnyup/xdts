package transport

import (
	"context"
)

// QueueSpec names a Node control inbox or a Pipeline checkpoint journal in
// this installation. Pipeline data queues are declared by their target
// consumers and do not need topology repair. Checkpoint names are pipeline
// IDs; their retained control journal never has an ordinary consumer.
type QueueSpec struct {
	Name       string   `json:"name"`
	Keys       []string `json:"keys,omitempty"`
	Checkpoint bool     `json:"checkpoint,omitempty"`
}

// QueueHealth reports the current registration and backlog for one logical queue.
type QueueHealth struct {
	Name      string `json:"name"`
	Exists    bool   `json:"exists"`
	Messages  int    `json:"messages"`
	Consumers int    `json:"consumers"`
	Error     string `json:"error,omitempty"`
}

// TopologyBus inspects or restores registrations without consuming, purging, or
// acquiring source leases. Restoring a deleted journal cannot recover its data.
type TopologyBus interface {
	InspectTopology(context.Context, []QueueSpec) ([]QueueHealth, error)
	RestoreTopology(context.Context, []QueueSpec) error
}
