package manager

import (
	"slices"
	"time"

	statemodel "xdts.io/mysql/internal/manager/state"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// retiredNodeCommandMessage is the outcome recorded on a command whose node was
// deleted before it could acknowledge the command.
const retiredNodeCommandMessage = "node was deleted before the command completed"

// retireNodeWork drops outbound messages and fails unfinished commands in the node deletion transaction.
func (m *Manager) retireNodeWork(nodeID string, now time.Time) (messages, commands int) {
	before := len(m.state.Outbox)
	m.state.Outbox = slices.DeleteFunc(m.state.Outbox, func(pending statemodel.OutboundMessage) bool {
		if pending.NodeID != nodeID {
			return false
		}
		delete(m.lastCommandProbe, pending.ID)
		return true
	})
	messages = before - len(m.state.Outbox)
	for _, command := range m.state.Snapshot.Commands {
		if command.NodeId != nodeID || !isActiveCommand(command.Status) {
			continue
		}
		command.Status = "FAILED"
		command.Message = retiredNodeCommandMessage
		command.CompletedAt = metav1.Timestamp(now)
		command.At = metav1.Timestamp(now)
		commands++
	}
	return messages, commands
}
