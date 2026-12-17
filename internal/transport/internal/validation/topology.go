package validation

import (
	"errors"
	"strings"

	"xdts.io/mysql/internal/transport"
)

// TopologySpecs validates logical queues and copies their route keys.
func TopologySpecs(input []transport.QueueSpec) ([]transport.QueueSpec, error) {
	if len(input) > 4096 {
		return nil, errors.New("too many P2P topology queues")
	}
	result := make([]transport.QueueSpec, len(input))
	for i, spec := range input {
		if spec.Name == "" || len(spec.Name) > 180 || strings.HasPrefix(spec.Name, "lease.") {
			return nil, errors.New("invalid P2P topology queue name")
		}
		if spec.Checkpoint && !ValidCheckpointName(spec.Name) {
			return nil, errors.New("invalid P2P checkpoint name")
		}
		result[i] = spec
		result[i].Keys = append([]string(nil), spec.Keys...)
	}
	return result, nil
}
